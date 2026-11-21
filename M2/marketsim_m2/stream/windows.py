"""Optional T15: keyed event-time watermark and five-minute curated summaries."""
import json

import pandas as pd

from marketsim_m2 import readers
from marketsim_m2.contracts.records import StreamBarRecord
from .cleaning import prepare_rows, references

BONUS_CURATED = "marketsim.bars.watermarked"
BONUS_REJECTED = "marketsim.bars.watermark-rejected"
WINDOW_TOPIC = "marketsim.bars.windows-5m"


class Watermark:
    def __init__(self, reference_tables=None):
        self.references = reference_tables or references()
        self.maximum = {}

    def observe(self, message):
        """Called in Kafka arrival order; invalid inputs cannot move the event-time clock."""
        record, reason, _ = readers.check_json_text(message["raw_payload"], StreamBarRecord)
        if reason:
            return False
        row = prepare_rows([dict(record, source_row=message["source_row"])], self.references).iloc[0]
        flags = ["flag_unknown_symbol", "flag_unknown_run", "flag_malformed_timestamp",
                 "flag_outside_session", "flag_invalid_ohlc", "flag_invalid_numeric_range",
                 "flag_missing_required_field"]
        if any(bool(row[f]) for f in flags if pd.notna(row[f])):
            return False
        key, instant = (record["run_id"], record["ticker"]), row["bar_start_utc"]
        previous = self.maximum.get(key)
        cutoff = previous - pd.Timedelta(seconds=60) if previous is not None else None
        late = cutoff is not None and instant < cutoff
        self.maximum[key] = max(previous, instant) if previous is not None else instant
        return bool(late)


def five_minute_windows(accepted):
    """Half-open UTC intervals, computed only from the accepted curated stream branch."""
    # shortcut: finalize at finite-session EOS; use incremental state for an unbounded feed.
    if accepted.empty:
        return []
    bars = accepted.sort_values(["bar_start_utc", "source_row"]).copy()
    bars["window_start"] = bars["bar_start_utc"].dt.floor("5min")
    grouped = bars.groupby(["run_id", "security_id", "window_start"], sort=True).agg(
        ticker_as_traded=("ticker_as_traded", "last"), open=("open", "first"), high=("high", "max"),
        low=("low", "min"), close=("close", "last"), volume=("volume", "sum"), bars=("bar_id", "count"))
    grouped = grouped.reset_index()
    grouped["window_end"] = grouped["window_start"] + pd.Timedelta(minutes=5)
    return json.loads(grouped.to_json(orient="records", date_format="iso", date_unit="us"))
