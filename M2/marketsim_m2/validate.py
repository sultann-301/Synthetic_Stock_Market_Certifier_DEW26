"""T21: two Spark analyses validated against an independent calculation, on a sample drawn with a fixed seed.

M2 brief, task 5: validate two of the persisted analyses against an independent calculation on a sample.

- **A1, daily OHLCV** (analytics.daily_ohlcv), against M1's own daily bars, M1/output/daily_derived.parquet, built
  in pandas in Milestone 1: a sample of 1,000 run-security-days.
- **S4, completeness and rejects** (analytics.completeness_and_rejects), against DuckDB straight over the files:
  expected bars from the raw pack (exchange_calendar.csv, symbols.csv, symbol_history.csv, events.json,
  sim_runs.json), accepted bars from M1's canonical bars (M1/output/canonical_bars/*.parquet) and rejected bars
  from M1's rejects (M1/output/rejects.parquet), for a sample of 8 securities in every run, plus the rows of the
  ticker that names no company and of the unknown run RUN-TEST.

Neither side touches the warehouse's tables or Spark: the Spark results are read as PostgreSQL holds them, and the
independent side reads only files M1 wrote or the course pack. Tolerances (decision M2-T21-3): counts exact, prices
within half a cent (Appendix A's reconciliation rule), ratios within 1e-9.

    .venv/bin/python -m marketsim_m2.validate          (or in the workbench: docker compose exec workbench ...)

writes output/spark_validation.csv (one row per check) and output/spark_validation_sample.csv (the sample);
docs/report.md#independent-validation reports them. Exit code 1 if any check fails.
"""
import json
import sys

import duckdb
import numpy as np
import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config

SEED = 2026
A1_SAMPLE = 1_000         # run-security-days of 10,926 (about 9 %)
S4_SAMPLE = 8             # securities of 31, each in all three runs
PRICE_TOLERANCE = 0.005   # half a cent, Appendix A
RATIO_TOLERANCE = 1e-9
REASONS = ("DUPLICATE_BAR", "UNKNOWN_SYMBOL", "UNKNOWN_RUN", "MALFORMED_TIMESTAMP", "OUTSIDE_SESSION",
           "INVALID_OHLC", "INVALID_NUMERIC_RANGE", "MISSING_REQUIRED_FIELD", "LATE_BEYOND_WATERMARK",
           "UNPARSEABLE_RECORD", "SCHEMA_VIOLATION")
M1_DAILY = config.M1_OUTPUT_DIR / "daily_derived.parquet"
M1_BARS = config.M1_OUTPUT_DIR / "canonical_bars"
M1_REJECTS = config.M1_OUTPUT_DIR / "rejects.parquet"
CHECKS_CSV = config.OUTPUT_DIR / "spark_validation.csv"
SAMPLE_CSV = config.OUTPUT_DIR / "spark_validation_sample.csv"


def _check(analysis, column, sample, kind, ours, theirs) -> dict:
    """One comparison of a column over the sample: the largest difference and how many rows exceed the tolerance."""
    ours, theirs = pd.Series(ours).reset_index(drop=True), pd.Series(theirs).reset_index(drop=True)
    both_missing = ours.isna() & theirs.isna()
    if kind == "exact":
        different = ~(both_missing | (ours == theirs))
        numeric = pd.api.types.is_numeric_dtype(ours) and not pd.api.types.is_bool_dtype(ours)
        largest = float((ours.astype(float) - theirs.astype(float)).abs().max()) if numeric else float(different.sum())
        tolerance = 0.0
    else:
        tolerance = PRICE_TOLERANCE if kind == "price" else RATIO_TOLERANCE
        gap = (ours.astype(float) - theirs.astype(float)).abs()
        different = ~(both_missing | (gap <= tolerance))
        largest = float(gap.max()) if gap.notna().any() else 0.0
    return {"analysis": analysis, "column": column, "rows": len(ours), "tolerance": kind if kind == "exact" else tolerance,
            "largest_difference": 0.0 if np.isnan(largest) else largest, "rows_outside": int(different.sum()),
            "passed": bool(different.sum() == 0), "sample": sample}


# --- A1 against M1's daily bars ------------------------------------------------------------------------

def validate_a1(engine, rng) -> tuple[list, pd.DataFrame]:
    ours = pd.read_sql("SELECT * FROM analytics.daily_ohlcv", engine)
    theirs = pd.read_parquet(M1_DAILY)
    theirs["trading_date"] = pd.to_datetime(theirs["trading_date"]).dt.date
    # M1's table has no return: recomputed here in pandas, from the previous day's adj_close in the same run.
    theirs = theirs.sort_values(["run_id", "security_id", "trading_date"])
    theirs["log_return"] = np.log(theirs["adj_close"] / theirs.groupby(["run_id", "security_id"])["adj_close"].shift())
    key = ["run_id", "security_id", "trading_date"]
    keys = theirs[key].sort_values(key).reset_index(drop=True)
    sample = keys.iloc[np.sort(rng.choice(len(keys), A1_SAMPLE, replace=False))].reset_index(drop=True)
    both = sample.merge(ours, on=key, how="left").merge(theirs, on=key, how="left", suffixes=("", "_m1"))
    label = f"{A1_SAMPLE:,} of {len(keys):,} run-security-days"
    checks = [_check("A1", "present in both", label, "exact", both["open"].notna(), both["open_m1"].notna())]
    for column, kind in [("ticker_as_traded", "exact"), ("open", "price"), ("high", "price"), ("low", "price"),
                         ("close", "price"), ("adj_close", "price"), ("volume", "exact"), ("bars", "exact"),
                         ("adj_factor", "ratio"), ("log_return", "ratio")]:
        checks.append(_check("A1", column, label, kind, both[column], both[f"{column}_m1"]))
    return checks, sample.assign(analysis="A1")


# --- S4 against DuckDB over the files ----------------------------------------------------------------------

def _runs() -> pd.DataFrame:
    """Each run's window from sim_runs.json, its latest export kept (RUN-2025B is exported twice)."""
    runs = json.loads((config.RAW_DIR / "sim_runs.json").read_text(encoding="utf-8"))
    table = pd.DataFrame([{"run_id": r["run_id"], "created_at": pd.Timestamp(r["created_at"]),
                           "window_start": r["window"]["start"], "window_end": r["window"]["end"]} for r in runs])
    return table.sort_values("created_at").groupby("run_id").tail(1).drop(columns="created_at")


def independent_s4(con) -> pd.DataFrame:
    """S4 from the files alone, per run and security (or delivered ticker when it names none)."""
    raw = config.RAW_DIR.as_posix()
    events = json.loads((config.RAW_DIR / "events.json").read_text(encoding="utf-8"))["events"]
    halts = pd.DataFrame([{"ticker": e["security"]["ticker"],
                           "day": pd.Timestamp(e["time"]).tz_convert("America/New_York").date(),
                           "minutes": e["details"]["duration_minutes"]} for e in events if e["type"] == "halt"])
    con.register("runs", _runs())
    con.register("halts", halts)
    return con.execute(f"""
        WITH calendar AS (
            SELECT date AS day, date_diff('minute', session_open, session_close) AS minutes
            FROM read_csv('{raw}/exchange_calendar.csv') WHERE is_trading_day),
        symbols AS (  -- one row per security: symbols.csv lists SEC009 twice, once as 'istk' (M1's finding)
            SELECT security_id, ticker, listing_date, delisting_date FROM read_csv('{raw}/symbols.csv')
            QUALIFY row_number() OVER (PARTITION BY security_id ORDER BY ticker = upper(ticker) DESC, ticker) = 1),
        tickers AS (  -- every ticker a security has had: its current one and any old one in the history
            SELECT ticker, security_id FROM symbols
            UNION SELECT old_value, security_id FROM read_csv('{raw}/symbol_history.csv') WHERE change_type = 'ticker'),
        listed AS (
            SELECT r.run_id, c.day, c.minutes, s.security_id, s.ticker
            FROM runs r JOIN calendar c ON c.day BETWEEN CAST(r.window_start AS DATE) AND CAST(r.window_end AS DATE)
            JOIN symbols s ON s.listing_date <= c.day AND (s.delisting_date IS NULL OR c.day < s.delisting_date)
            UNION ALL
            SELECT r.run_id, c.day, c.minutes, 'INDEX', 'INDEX'
            FROM runs r JOIN calendar c ON c.day BETWEEN CAST(r.window_start AS DATE) AND CAST(r.window_end AS DATE)),
        expected AS (
            SELECT l.run_id, l.security_id, sum(l.minutes - coalesce(h.minutes, 0)) AS expected_bars
            FROM listed l LEFT JOIN halts h ON h.ticker = l.ticker AND h.day = l.day
            GROUP BY ALL),
        accepted AS (
            SELECT run_id, security_id, count(*) AS accepted_bars
            FROM read_parquet('{M1_BARS.as_posix()}/*.parquet') GROUP BY ALL),
        refused AS (
            SELECT j.run_id, t.security_id, CASE WHEN t.security_id IS NULL THEN j.ticker END AS unresolved_ticker,
                   j.reject_reason
            FROM read_parquet('{M1_REJECTS.as_posix()}') j LEFT JOIN tickers t ON t.ticker = j.ticker
            WHERE j.source_file = 'bars_1m.parquet'),
        refused_by AS (
            SELECT run_id, security_id, unresolved_ticker, count(*) AS rejected_bars,
                   {", ".join(f"count(*) FILTER (WHERE reject_reason = '{r}') AS {r.lower()}" for r in REASONS)}
            FROM refused GROUP BY ALL)
        SELECT coalesce(e.run_id, a.run_id, f.run_id) AS run_id,
               coalesce(e.security_id, a.security_id, f.security_id) AS security_id, f.unresolved_ticker,
               e.expected_bars, coalesce(a.accepted_bars, 0) AS accepted_bars,
               coalesce(f.rejected_bars, 0) AS rejected_bars,
               {", ".join(f"coalesce(f.{r.lower()}, 0) AS {r.lower()}" for r in REASONS)}
        FROM expected e
        FULL JOIN accepted a ON a.run_id = e.run_id AND a.security_id = e.security_id
        FULL JOIN refused_by f ON f.run_id = coalesce(e.run_id, a.run_id)
                              AND f.security_id IS NOT DISTINCT FROM coalesce(e.security_id, a.security_id)
                              AND f.unresolved_ticker IS NULL
        """).df()  # a ticker naming no security joins nothing above, so the FULL JOIN keeps it as its own row


def validate_s4(engine, rng) -> tuple[list, pd.DataFrame]:
    ours = pd.read_sql("SELECT * FROM analytics.completeness_and_rejects", engine)
    con = duckdb.connect()
    theirs = independent_s4(con)
    con.close()
    securities = sorted(ours["security_id"].dropna().unique())
    chosen = sorted(rng.choice(securities, S4_SAMPLE, replace=False))
    special = ours[ours["security_id"].isna() | (ours["run_id"] == "RUN-TEST")]
    sample = pd.concat([ours[ours["security_id"].isin(chosen) & (ours["run_id"] != "RUN-TEST")], special])
    ours_sample = sample.assign(unresolved_ticker=np.where(sample["security_id"].isna(), sample["symbol"], None))
    key = ["run_id", "security_id", "unresolved_ticker"]
    theirs = theirs.assign(unresolved_ticker=theirs["unresolved_ticker"].where(theirs["security_id"].isna()))
    both = ours_sample.merge(theirs, on=key, how="left", suffixes=("", "_files"))
    label = (f"{S4_SAMPLE} of {len(securities)} securities x 3 runs ({', '.join(chosen)}), "
             f"plus {len(special)} rows of RUN-TEST and unresolved tickers")
    checks = [_check("S4", "present in both", label, "exact", both["accepted_bars"].notna(), both["accepted_bars_files"].notna())]
    for column in ["expected_bars", "accepted_bars", "rejected_bars", *[r.lower() for r in REASONS]]:
        checks.append(_check("S4", column, label, "exact", both[column], both[f"{column}_files"]))
    completeness = both["accepted_bars_files"] / both["expected_bars_files"]
    rate = both["rejected_bars_files"] / (both["accepted_bars_files"] + both["rejected_bars_files"])
    checks.append(_check("S4", "completeness", label, "ratio", both["completeness"], completeness))
    checks.append(_check("S4", "reject_rate", label, "ratio", both["reject_rate"], rate))
    sample_rows = both[["run_id", "security_id", "symbol"]].assign(analysis="S4")
    return checks, sample_rows


def run() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Both validations; (checks, sample)."""
    engine = sa.create_engine(config.POSTGRES_URL)
    rng = np.random.default_rng(SEED)
    try:
        a1, a1_sample = validate_a1(engine, rng)
        s4, s4_sample = validate_s4(engine, rng)
    finally:
        engine.dispose()
    checks = pd.DataFrame(a1 + s4)
    sample = pd.concat([a1_sample, s4_sample], ignore_index=True)
    return checks, sample


def main() -> int:
    pd.set_option("display.width", 200)
    checks, sample = run()
    checks.to_csv(CHECKS_CSV, index=False, lineterminator="\n")
    sample.to_csv(SAMPLE_CSV, index=False, lineterminator="\n")
    print(checks.drop(columns="sample").to_string(index=False))
    failed = checks[~checks["passed"]]
    print(f"\n{len(checks) - len(failed)} of {len(checks)} checks passed; wrote {CHECKS_CSV.name} and {SAMPLE_CSV.name}")
    return 1 if len(failed) else 0


if __name__ == "__main__":
    sys.exit(main())
