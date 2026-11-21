"""T10: the aggregates, rebuilt in SQL from the facts, and the checks that they are right.

aggregates.sql holds the SQL, step by step; build() runs every step in one transaction, so a failure
leaves every aggregate as it was and a rerun gives the same rows (decision M2-T10-6). checks() asks the
warehouse whether its own pieces agree, and compare_with_m1() puts metrics 1 to 4 beside M1's
output/metrics.csv: they must be equal, numerator and denominator alike (M2-T10-7).
"""
import re
from pathlib import Path
from time import perf_counter

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config

AGGREGATES_SQL = Path(__file__).with_name("aggregates.sql")
SCHEMA = "dw"
AGGREGATES = ["symbol_daily_stats", "run_daily_market", "data_quality_metrics"]
M1_METRICS = config.M1_OUTPUT_DIR / "metrics.csv"
COMPARISON_COLUMNS = ["metric", "run_id", "numerator", "numerator_m1", "denominator", "denominator_m1",
                      "value", "value_m1", "equal"]


def steps(text: str | None = None) -> list:
    """(name, SQL) of each step of aggregates.sql, in order."""
    text = AGGREGATES_SQL.read_text(encoding="utf-8") if text is None else text
    parts = re.split(r"^-- step: (.+)$", text, flags=re.MULTILINE)
    return [(name.strip(), sql.strip()) for name, sql in zip(parts[1::2], parts[2::2])]


def build(connectable) -> pd.DataFrame:
    """Rebuild every aggregate in one transaction; one report row per step (rows written, seconds).

    Given an engine, the rebuild is its own transaction. Given a connection, it runs inside the caller's.
    """
    if isinstance(connectable, sa.Engine):
        with connectable.begin() as connection:
            return build(connection)
    report = []
    for name, sql in steps():
        started = perf_counter()
        result = connectable.exec_driver_sql(sql)
        report.append({"step": name, "rows": result.rowcount if result.rowcount >= 0 else pd.NA,
                       "seconds": round(perf_counter() - started, 1)})
    return pd.DataFrame(report).astype({"rows": "Int64"})


def read(connectable, query: str, **params) -> pd.DataFrame:
    if isinstance(connectable, sa.Engine):
        with connectable.connect() as connection:
            return read(connection, query, **params)
    return pd.read_sql(sa.text(query), connectable, params=params)


def metrics(connectable) -> pd.DataFrame:
    return read(connectable, "SELECT * FROM dw.data_quality_metrics ORDER BY metric, run_id")


def checks(connectable) -> dict:
    """What the warehouse says about itself; every count but `days` must be 0.

    - vendor_disagreements: days where dw.vendor_comparison, done again in SQL, and M1's verdict in
      fact_bar_daily disagree (status or mismatched fields);
    - missing_in_ours: vendor days with no daily bar of ours;
    - unexpected_days: days with accepted bars that dw.expected_bars does not expect (M1 stops on these);
    - first_returns_not_empty: a security's first day in a run with a return.
    """
    found = read(connectable, """
        SELECT
          (SELECT count(*) FROM dw.vendor_comparison) AS days,
          (SELECT count(*) FROM dw.vendor_comparison c JOIN dw.fact_bar_daily d USING (run_id, security_id, trading_date)
           WHERE c.status IS DISTINCT FROM d.vendor_status
              OR c.mismatched_fields IS DISTINCT FROM d.vendor_mismatched_fields) AS vendor_disagreements,
          (SELECT count(*) FROM dw.vendor_comparison WHERE status = 'missing_in_ours') AS missing_in_ours,
          (SELECT count(*) FROM (SELECT DISTINCT run_id, security_id, trading_date FROM dw.fact_bar_1m
                                 WHERE source_file = 'bars_1m.parquet') a
           WHERE NOT EXISTS (SELECT 1 FROM dw.expected_bars e WHERE e.run_id = a.run_id
                             AND e.security_id = a.security_id AND e.trading_date = a.trading_date)) AS unexpected_days,
          (SELECT count(*) FROM (SELECT log_return, row_number() OVER (PARTITION BY run_id, security_id
                                                                      ORDER BY trading_date) AS day
                                 FROM dw.symbol_daily_stats) s
           WHERE day = 1 AND log_return IS NOT NULL) AS first_returns_not_empty
    """)
    return {name: int(value) for name, value in found.iloc[0].items()}


def m1_metrics(path: Path = M1_METRICS) -> pd.DataFrame:
    """M1's per-run and all-run rows of metrics 1 to 4, with run_id 'ALL' for all runs.

    round_trip: pandas' default CSV parser is fast but not exact, and reads 0.0050059355284176685 as
    0.0050059355284176; the exact parser gives back the very number M1 wrote.
    """
    m1 = pd.read_csv(path, dtype={"run_id": "string"}, float_precision="round_trip")
    m1 = m1[m1["scope"].isin(["run", "all"])].copy()
    m1["run_id"] = m1["run_id"].fillna("ALL").replace("", "ALL")
    return m1[["metric", "run_id", "numerator", "denominator", "value"]]


def compare_with_m1(connectable, path: Path = M1_METRICS) -> pd.DataFrame:
    """Every M1 row beside ours: equal when numerator, denominator and value are exactly the same."""
    ours = metrics(connectable)[["metric", "run_id", "numerator", "denominator", "value"]]
    both = m1_metrics(path).merge(ours, on=["metric", "run_id"], how="left", suffixes=("_m1", ""))
    both["equal"] = ((both["numerator"] == both["numerator_m1"]) & (both["denominator"] == both["denominator_m1"])
                     & (both["value"] == both["value_m1"]))
    return both[COMPARISON_COLUMNS].sort_values(["metric", "run_id"], ignore_index=True)
