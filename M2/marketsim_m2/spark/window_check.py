"""T23 (bonus): A3's rolling 20-day correlation with a Window spec, checked against a version without one.

The M2 brief's bonus: one Spark analysis done with a window function and checked against a non-window version.
A3 (analytics.rolling_correlation, rangeBetween(-19, 0) over each pair's trading days) is computed again by
analyses_df.rolling_correlation_without_window (a self-join of each pair-day with the pair's previous 19 trading
days, then a groupBy), and the two are compared on every pair and day: the same rows, the same number of days in
each frame, empty correlations in the same places, and every correlation within 1e-9 (decision M2-T23-2).

    docker compose exec workbench python -m marketsim_m2.spark.window_check

writes output/window_check.csv; docs/report.md#independent-validation reports it. Exit code 1 if they disagree.
"""
import sys
import time

import pandas as pd

from marketsim_m2 import config
from marketsim_m2.spark import analyses_df, session, skew

TOLERANCE = 1e-9
CHECK_CSV = config.OUTPUT_DIR / "window_check.csv"
KEY = ["run_id", "security_a", "security_b", "trading_date"]


def compare(spark) -> dict:
    """Both versions computed from the same daily returns, joined on every key, and the differences counted."""
    from pyspark.sql import functions as F

    spark.catalog.clearCache()
    data = analyses_df.inputs(spark)
    daily = analyses_df.daily_ohlcv(data).cache()
    daily.count()
    measured = {}
    frames = {"window": analyses_df.rolling_correlation(daily, data),
              "self_join": analyses_df.rolling_correlation_without_window(daily, data)}
    for name, frame in frames.items():  # each run once, timed, and what it shuffled read back from Spark's REST API
        # Summing both columns makes Spark compute them: a bare count() lets the optimizer drop an unread window.
        before = max((e["id"] for e in skew._executions()), default=-1)
        started = time.perf_counter()
        frame.agg(F.sum("days"), F.sum("correlation")).collect()
        measured[f"{name}_seconds"] = round(time.perf_counter() - started, 3)
        ran = skew.what_ran([e for e in skew._executions() if e["id"] > before])
        measured[f"{name}_rows_shuffled"] = ran["rows_shuffled"]
    w = frames["window"].select(*KEY, F.col("days").alias("days_w"), F.col("correlation").alias("corr_w"))
    j = frames["self_join"].select(*KEY, F.col("days").alias("days_j"), F.col("correlation").alias("corr_j"))
    both = w.join(j, KEY, "full_outer")
    result = both.agg(
        F.count("*").alias("rows"),
        F.count("days_w").alias("rows_window"), F.count("days_j").alias("rows_self_join"),
        F.count_if(F.col("days_w") != F.col("days_j")).alias("days_differ"),
        F.count("corr_w").alias("correlations_window"), F.count("corr_j").alias("correlations_self_join"),
        F.count_if(F.col("corr_w").isNull() != F.col("corr_j").isNull()).alias("empty_differ"),
        F.max(F.abs(F.col("corr_w") - F.col("corr_j"))).alias("largest_difference"),
        F.count_if(F.abs(F.col("corr_w") - F.col("corr_j")) > TOLERANCE).alias("outside_tolerance"),
        F.count_if(F.col("corr_w").isNull() & (F.col("days_w") < analyses_df.ROLLING_DAYS)).alias("empty_short_frames"),
        F.countDistinct("run_id", "security_a", "security_b").alias("pairs"),
    ).first().asDict()
    stored = session.read_query(spark, "SELECT count(*) AS n, count(correlation) AS c FROM analytics.rolling_correlation").first()
    daily.unpersist()
    result.update(measured)
    result["persisted_rows"], result["persisted_correlations"] = stored["n"], stored["c"]
    result["tolerance"] = TOLERANCE
    result["agree"] = bool(result["rows"] == result["rows_window"] == result["rows_self_join"]
                           and result["days_differ"] == 0 and result["empty_differ"] == 0
                           and result["outside_tolerance"] == 0)
    return result


def main() -> int:
    spark = session.get_spark()
    try:
        result = compare(spark)
    finally:
        spark.stop()
    pd.DataFrame([result]).to_csv(CHECK_CSV, index=False, lineterminator="\n", float_format="%.6g")
    for key, value in result.items():
        print(f"{key:<26} {value}")
    print(f"\nwindow and self-join {'agree' if result['agree'] else 'DISAGREE'}; wrote {CHECK_CSV.name}")
    return 0 if result["agree"] else 1


if __name__ == "__main__":
    sys.exit(main())
