"""T22: the twelve required metrics of the project overview (section 4), defined in the Dataset Description
(Appendix A), computed in Spark, each with its population, time window, null policy and estimator.

    1  bar completeness                 Spark SQL     compared with M1 (and T10's SQL)
    2  OHLC validity rate               Spark SQL     compared with M1
    3  minute-to-daily reconciliation   Spark SQL     compared with M1
    4  rejected and late-record rates   Spark SQL     compared with M1
    5  annualised realised volatility   DataFrame API
    6  range-based volatility, ratio    DataFrame API
    7  skew and excess kurtosis         DataFrame API (Spark's population moments, and the sample-adjusted ones)
    8  volatility memory                DataFrame API (A5's index rows)
    9  leverage effect                  DataFrame API
    10 intraday price and volume shape  DataFrame API
    11 correlation by regime            Spark SQL     (S3's pairs, our regimes)
    12 regime detection                 pandas, once: our labels (T17) against the held-out labels

Metrics 1 to 11 are written to analytics.required_metrics and output/required_metrics.csv.
Their maintained explanation is in docs/metrics.md:

    docker compose exec workbench python -m marketsim_m2.metrics

Metric 12 is scored once, by a separate command that refuses to run again (decision M2-T22-6):

    docker compose exec workbench python -m marketsim_m2.metrics --score-regimes

It opens the held-out labels for the first and only time, records the fingerprints of the labels it scored and of
the rule's code, and writes output/regime_score.csv; afterwards the rule must not change (a test checks the
fingerprints). This file is the one place that names the labels file; the classifier never does (T17).
"""
import argparse
import hashlib
import json
import math
import sys
import time

import numpy as np
import pandas as pd

from marketsim_m2 import config

METRICS_CSV = config.OUTPUT_DIR / "required_metrics.csv"
M1_COMPARISON_CSV = config.OUTPUT_DIR / "required_metrics_vs_m1.csv"
SCORE_CSV = config.OUTPUT_DIR / "regime_score.csv"
CONFUSION_CSV = config.OUTPUT_DIR / "regime_confusion.csv"
SCORE_RECORD = config.OUTPUT_DIR / "regime_score_record.json"
LABELS_FILE = config.RAW_DIR / "regime_labels.csv"
OUR_LABELS = config.OUTPUT_DIR / "regime_ours.csv"
REGIME_CODE = config.M2_DIR / "marketsim_m2" / "regime.py"
STATES = ("calm", "normal", "stressed")
ANNUAL = math.sqrt(252)

# Each metric's definition and policy (Appendix A asks for the population, the time window and the null policy).
POLICY = {
    1: ("bar_completeness", "accepted bars / expected bars",
        "every trading day of each run's window; every company listed that day, and the index; expected = session "
        "minutes less announced halts (dw.expected_bars)", "2 January to 30 June 2025",
        "a missing bar counts as not accepted; nothing is imputed", "exact counts (Spark SQL sum)"),
    2: ("ohlc_validity_rate", "bars with low <= open, close <= high and all four prices > 0 / bars checked",
        "every received row of bars_1m.parquet (accepted and rejected) whose four prices are present",
        "the batch window", "a bar with an empty price is not checked (left out of both sides)",
        "exact counts; rejected prices read back from the raw payload (get_json_object, try_cast)"),
    3: ("reconciliation_rate", "derived daily bars matching the vendor's / days compared (matched or mismatched)",
        "every run-security-day on both sides; prices within half a cent, volume exact, on the vendor's "
        "conventions (adjusted prices, volume in its unit)", "the batch window",
        "days missing on either side are reported apart, not compared", "exact counts; the volume unit from the "
        "exact median ratio per security (percentile, not approximate)"),
    4: ("rejected_rate; late_rate", "rejected / received; late-accepted / accepted (late: received more than 60 s "
        "after the bar ended)", "every row of bars_1m.parquet; late among accepted bars", "the batch window",
        "every received row counts once, whatever its reason", "exact counts"),
    5: ("realised_volatility", "standard deviation of daily log returns x sqrt(252)",
        "per run and security (every company, and the index); daily log returns on adj_close, close to close",
        "each security's trading days in the window", "a run's first day has no return (left out, never 0)",
        "stddev_samp (sample, n - 1)"),
    6: ("parkinson_volatility; parkinson_to_realised", "sqrt(mean of ln(H/L)^2 / (4 ln 2)) x sqrt(252), and its "
        "ratio to realised", "per run and security, the same days as metric 5", "the window",
        "the first day is left out with its return, so both use the same days", "avg, sqrt"),
    7: ("skewness; excess_kurtosis", "third and fourth standardised moments of daily index log returns; excess "
        "subtracts 3", "the index's daily log returns, per run", "the window (122 returns)",
        "the first day has no return", "Spark skewness() and kurtosis(): population moments (kurtosis already "
        "excess); the sample-adjusted versions, as pandas' skew() and kurt(), reported beside them"),
    8: ("volatility_memory", "correlation of |r_t| with |r_(t-k)|, k = 1, 5, 20 trading days",
        "the index's absolute daily log returns, per run (A5)", "the window",
        "pairs of days where both returns exist", "corr (Pearson) over a self-join on the trading-day number"),
    9: ("leverage_effect", "correlation of today's index return with tomorrow's absolute return",
        "the index's daily log returns, per run, each day with the next trading day", "the window (121 pairs)",
        "the last day has no tomorrow, the first no return", "corr (Pearson)"),
    10: ("intraday_shape; intraday_volume_shape", "mean absolute index minute return, and mean company volume "
         "per accepted minute bar, in the first and last 30 minutes / the same over 12:00 to 13:30",
         "index adjacent-minute log returns for price; companies only (INDEX excluded) for volume", "every full "
         "trading day of the window (the 17 April early close left out)",
         "price: minute 0 has no return and gaps break returns; volume: use every accepted bar, including minute 0, "
         "without filling missing bars; zero or absent midday volume gives no ratio", "avg (ratios of means)"),
    11: ("correlation_by_regime", "mean over pairs of companies of the correlation of their daily log returns "
         "over the days of each regime (our own regimes, T17)", "every pair of companies with at least 10 common "
         "days in the regime, per run (S3)", "the window's days of each regime", "pairs with fewer days are left "
         "out", "corr (Pearson) per pair, then avg; the median with percentile_approx, accuracy 10,000 "
         "(relative error 1/10,000)"),
    12: ("regime_precision; regime_recall", "per regime: precision = days we label it that truly are / days we "
         "label it; recall = days truly in it that we label it / days truly in it", "every run-day, per run and all "
         "runs together", "the window (369 run-days)", "every run-day has one label on both sides",
         "exact counts, scored once"),
}


# --- Metrics 1 to 4, in Spark SQL --------------------------------------------------------------------------

DATA_QUALITY = """
WITH received AS (  -- every row of bars_1m.parquet once: accepted (the lake) and rejected (read back from its payload)
    SELECT run_id, open, high, low, close, false AS rejected, lateness_s FROM bars
    UNION ALL
    SELECT get_json_object(raw_payload, '$.run_id'),
           try_cast(get_json_object(raw_payload, '$.open') AS DOUBLE), try_cast(get_json_object(raw_payload, '$.high') AS DOUBLE),
           try_cast(get_json_object(raw_payload, '$.low') AS DOUBLE), try_cast(get_json_object(raw_payload, '$.close') AS DOUBLE),
           true, NULL
    FROM rejected_payloads),
checked AS (
    SELECT run_id, rejected, lateness_s,
           open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL AND close IS NOT NULL AS is_checked,
           open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL AND close IS NOT NULL
             AND low <= least(open, close) AND greatest(open, close) <= high AND least(open, high, low, close) > 0 AS is_valid
    FROM received),
accepted_days AS (
    SELECT run_id, security_id, trading_date, count(*) AS bars FROM bars GROUP BY run_id, security_id, trading_date),
completeness AS (
    SELECT e.run_id, e.expected_bars, coalesce(a.bars, 0) AS accepted_bars
    FROM expected_bars e LEFT JOIN accepted_days a
      ON a.run_id = e.run_id AND a.security_id = e.security_id AND a.trading_date = e.trading_date)
SELECT 1 AS number, 'bar_completeness' AS metric, CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END AS run_id,
       CAST(sum(accepted_bars) AS DOUBLE) AS numerator, CAST(sum(expected_bars) AS DOUBLE) AS denominator
FROM completeness GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 2, 'ohlc_validity_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count_if(is_valid), count_if(is_checked)
FROM checked GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 4, 'rejected_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END, count_if(rejected), count(*)
FROM checked GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 4, 'late_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count_if(lateness_s > 60), count(*)
FROM checked WHERE NOT rejected GROUP BY GROUPING SETS ((run_id), ())
"""

RECONCILIATION = """
-- Metric 3 on the vendor's conventions (M1's policy 5, as T10's dw.vendor_comparison): the vendor quotes prices
-- adjusted (x adj_factor) and some securities' volume in a unit (10, 100, ...), found as the power of ten nearest
-- the exact median of our volume / adj_factor / vendor volume when within 1 %. The converted volume is rounded half
-- to even (bround), as M1's pandas does and as the vendor does: FENM's vendor volume is in hundreds, and on 4 days ours
-- ends in exactly half a hundred (9,238.5 -> 9,238). Spark's round() goes half up and missed 3 of them (M2-T22-4).
WITH both_sides AS (
    SELECT /*+ BROADCAST(v) */ d.run_id, d.security_id, d.trading_date, d.adj_factor, d.open, d.high, d.low, d.close,
           d.volume, v.open AS v_open, v.high AS v_high, v.low AS v_low, v.close AS v_close, v.volume AS v_volume
    FROM daily_ohlcv d JOIN vendor v
      ON v.run_id = d.run_id AND v.security_id = d.security_id AND v.trading_date = d.trading_date),
ratios AS (
    SELECT security_id, percentile(volume / adj_factor / v_volume, 0.5) AS ratio FROM both_sides GROUP BY security_id),
units AS (
    SELECT security_id,
           CASE WHEN pow(10D, round(log10(ratio))) >= 1 AND abs(ratio / pow(10D, round(log10(ratio))) - 1) < 0.01
                THEN pow(10D, round(log10(ratio))) ELSE 1D END AS unit
    FROM ratios),
verdicts AS (
    SELECT b.run_id,
           CASE WHEN abs(b.open * b.adj_factor - b.v_open) > 0.005D + 1e-9D OR abs(b.high * b.adj_factor - b.v_high) > 0.005D + 1e-9D
                  OR abs(b.low * b.adj_factor - b.v_low) > 0.005D + 1e-9D OR abs(b.close * b.adj_factor - b.v_close) > 0.005D + 1e-9D
                  OR bround(b.volume / b.adj_factor / u.unit) <> b.v_volume THEN 'mismatched' ELSE 'matched' END AS status,
           CASE WHEN abs(b.open - b.v_open) > 0.005D + 1e-9D OR abs(b.high - b.v_high) > 0.005D + 1e-9D
                  OR abs(b.low - b.v_low) > 0.005D + 1e-9D OR abs(b.close - b.v_close) > 0.005D + 1e-9D
                  OR b.volume <> b.v_volume THEN 'mismatched' ELSE 'matched' END AS status_as_delivered
    FROM both_sides b JOIN units u ON u.security_id = b.security_id),
missing AS (
    SELECT d.run_id, 'missing_at_vendor' AS side FROM daily_ohlcv d LEFT ANTI JOIN vendor v
      ON v.run_id = d.run_id AND v.security_id = d.security_id AND v.trading_date = d.trading_date
    UNION ALL
    SELECT v.run_id, 'missing_in_ours' FROM vendor v LEFT ANTI JOIN daily_ohlcv d
      ON v.run_id = d.run_id AND v.security_id = d.security_id AND v.trading_date = d.trading_date),
every_day AS (
    SELECT run_id, status, status_as_delivered FROM verdicts
    UNION ALL SELECT run_id, side, side FROM missing)
SELECT 3 AS number, 'reconciliation_rate' AS metric, CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END AS run_id,
       CAST(count_if(status = 'matched') AS DOUBLE) AS numerator,
       CAST(count_if(status IN ('matched', 'mismatched')) AS DOUBLE) AS denominator
FROM every_day GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 3, 'reconciliation_rate_as_delivered', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count_if(status_as_delivered = 'matched'), count_if(status_as_delivered IN ('matched', 'mismatched'))
FROM every_day GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 3, 'reconciliation_missing_at_vendor', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count_if(status = 'missing_at_vendor'), count(*)
FROM every_day GROUP BY GROUPING SETS ((run_id), ())
UNION ALL
SELECT 3, 'reconciliation_missing_in_ours', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count_if(status = 'missing_in_ours'), count(*)
FROM every_day GROUP BY GROUPING SETS ((run_id), ())
"""

CORRELATION_BY_REGIME = """
-- Metric 11: per run and regime, the mean (and median) of every pair's correlation over that regime's days (S3).
SELECT 11 AS number, 'correlation_by_regime' AS metric, run_id, regime AS subject, avg(correlation) AS value,
       count(*) AS n, percentile_approx(correlation, 0.5, 10000) AS median
FROM pair_regime_correlation WHERE relation = 'all' GROUP BY run_id, regime
"""


def _rows(frame, number, metric, subject, value, n=None, **extra) -> pd.DataFrame:
    table = frame.copy()
    table = table.assign(number=number, metric=metric, subject=subject, value=table[value],
                         n=table[n] if n else np.nan, **{k: table[v] for k, v in extra.items()})
    return table


def intraday_volume(data):
    """Metric 10: mean company volume per bar at the edges / midday, on full-length days."""
    from pyspark.sql import functions as F

    companies = F.broadcast(data["dim_symbol"].where("NOT is_index").select("security_id"))
    full = F.broadcast(data["dim_date"].where("is_trading_day AND NOT is_early_close")
                       .select(F.col("date").alias("trading_date")))
    clock = F.broadcast(data["dim_time"].select("minute_of_session", "band_normal_day"))
    bars = (data["bars"].select("run_id", "security_id", "trading_date", "minute_of_session", "volume")
            .join(companies, "security_id").join(full, "trading_date").join(clock, "minute_of_session"))
    means = bars.groupBy("run_id").agg(
        F.avg(F.when(F.col("band_normal_day").isin("open", "close"), F.col("volume"))).alias("edges"),
        F.avg(F.when(F.col("band_normal_day") == "midday", F.col("volume"))).alias("midday"),
        F.countDistinct("trading_date").alias("n"))
    return means.withColumn("value", F.when(F.col("midday") > 0, F.col("edges") / F.col("midday")))


def compute(spark) -> pd.DataFrame:
    """Metrics 1 to 11, one row per metric, run and subject, with their numerators where they are counts."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from marketsim_m2.spark import analyses_df, analyses_sql, session

    data = analyses_df.inputs(spark)
    frames = analyses_df.build(spark, data)
    frames.update(analyses_sql.build(spark, data, frames))  # registers the views; S3's pairs among them
    session.read_query(spark, "SELECT run_id, raw_payload FROM dw.fact_rejected_record "
                              "WHERE source_file = 'bars_1m.parquet'").createOrReplaceTempView("rejected_payloads")
    session.read_query(spark, "SELECT run_id, security_id, trading_date, open, high, low, close, volume "
                              "FROM dw.fact_vendor_daily").createOrReplaceTempView("vendor")
    parts = []

    # 1 to 4 (Spark SQL)
    counts = pd.concat([spark.sql(DATA_QUALITY).toPandas(), spark.sql(RECONCILIATION).toPandas()], ignore_index=True)
    counts["value"] = counts["numerator"] / counts["denominator"]
    counts["subject"] = "all bars"
    parts.append(counts)

    # 5 and 6 (DataFrame API, from A2's rows over all days)
    vol = (frames["volatility_by_regime"].where(F.col("regime") == "all")
           .select("run_id", "ticker", "is_index", "days", "realised_vol", "parkinson_vol", "parkinson_to_realised")
           .toPandas())
    for number, metric, column in [(5, "realised_volatility", "realised_vol"), (6, "parkinson_volatility", "parkinson_vol"),
                                   (6, "parkinson_to_realised", "parkinson_to_realised")]:
        parts.append(vol.assign(number=number, metric=metric, subject=vol["ticker"], value=vol[column], n=vol["days"]))
        companies = vol[~vol["is_index"]].groupby("run_id").agg(value=(column, "mean"), n=("ticker", "size")).reset_index()
        parts.append(companies.assign(number=number, metric=metric, subject="companies (mean)"))

    # 7 (DataFrame API): Spark's population moments, and the sample-adjusted ones pandas reports
    index = frames["daily_ohlcv"].where(F.col("is_index") & F.col("log_return").isNotNull())
    moments = (index.groupBy("run_id").agg(F.count("*").alias("n"), F.skewness("log_return").alias("g1"),
                                            F.kurtosis("log_return").alias("g2")).toPandas())
    n = moments["n"]
    moments["G1"] = moments["g1"] * np.sqrt(n * (n - 1)) / (n - 2)
    moments["G2"] = ((n + 1) * moments["g2"] + 6) * (n - 1) / ((n - 2) * (n - 3))
    for metric, column, subject in [("skewness", "g1", "index (Spark skewness, population)"),
                                    ("skewness", "G1", "index (sample-adjusted, as pandas skew)"),
                                    ("excess_kurtosis", "g2", "index (Spark kurtosis, population)"),
                                    ("excess_kurtosis", "G2", "index (sample-adjusted, as pandas kurt)")]:
        parts.append(moments.assign(number=7, metric=metric, subject=subject, value=moments[column]))

    # 8 (A5's index rows)
    memory = frames["volatility_memory"].where("is_index").toPandas()
    parts.append(memory.assign(number=8, metric="volatility_memory", subject="index, lag " + memory["lag"].astype(str),
                               value=memory["autocorrelation"], n=memory["pairs"]))

    # 9 (DataFrame API)
    days = Window.partitionBy("run_id").orderBy("trading_date")
    leverage = (index.withColumn("tomorrow", F.lead("abs_log_return").over(days))
                .groupBy("run_id").agg(F.corr("log_return", "tomorrow").alias("value"),
                                       F.count("tomorrow").alias("n")).toPandas())
    parts.append(leverage.assign(number=9, metric="leverage_effect", subject="index"))

    # 10 (DataFrame API)
    clock = F.broadcast(data["dim_time"].select("minute_of_session", "band_normal_day"))
    full = F.broadcast(data["dim_date"].where("is_trading_day AND NOT is_early_close").select(F.col("date").alias("trading_date")))
    minutes = Window.partitionBy("run_id", "trading_date").orderBy("minute_of_session")
    moves = (data["bars"].where(F.col("security_id") == "INDEX")
             .select("run_id", "trading_date", "minute_of_session", "adj_close").join(full, "trading_date").join(clock, "minute_of_session")
             .withColumn("a", F.abs(F.log("adj_close") - F.lag(F.log("adj_close")).over(minutes)))
             .withColumn("gap", F.col("minute_of_session") - F.lag("minute_of_session").over(minutes))
             .where("gap = 1"))
    shape = (moves.groupBy("run_id")
             .agg(F.avg(F.when(F.col("band_normal_day").isin("open", "close"), F.col("a"))).alias("edges"),
                  F.avg(F.when(F.col("band_normal_day") == "midday", F.col("a"))).alias("midday"),
                  F.countDistinct("trading_date").alias("n")).toPandas())
    shape["value"] = shape["edges"] / shape["midday"]
    parts.append(shape.assign(number=10, metric="intraday_shape", subject="index, (first + last 30 min) / 12:00-13:30"))
    volume = intraday_volume(data).toPandas()
    parts.append(volume.assign(number=10, metric="intraday_volume_shape",
                               subject="companies, (first + last 30 min) / 12:00-13:30"))

    # 11 (Spark SQL on S3's pairs)
    regimes = spark.sql(CORRELATION_BY_REGIME).toPandas()
    parts.append(regimes)
    rise = regimes.pivot(index="run_id", columns="subject", values="value").reset_index()
    parts.append(rise.assign(number=11, metric="correlation_by_regime", subject="stressed - calm",
                             value=rise["stressed"] - rise["calm"]))

    table = pd.concat(parts, ignore_index=True)
    columns = ["number", "metric", "run_id", "subject", "value", "numerator", "denominator", "n"]
    return table.reindex(columns=columns).sort_values(["number", "metric", "run_id", "subject"], ignore_index=True)


def compare_with_m1(table: pd.DataFrame) -> pd.DataFrame:
    """Metrics 1 to 4 beside M1's (M1/output/metrics.csv): numerator, denominator and value."""
    from marketsim_m2.warehouse import aggregates

    m1 = aggregates.m1_metrics()
    ours = table[table["number"] <= 4][["metric", "run_id", "numerator", "denominator", "value"]]
    both = m1.merge(ours, on=["metric", "run_id"], how="left", suffixes=("_m1", ""))
    both["equal_counts"] = (both["numerator"] == both["numerator_m1"]) & (both["denominator"] == both["denominator_m1"])
    both["value_difference"] = (both["value"] - both["value_m1"]).abs()
    return both.sort_values(["metric", "run_id"], ignore_index=True)


def policies() -> pd.DataFrame:
    return pd.DataFrame([{"number": k, "metrics": v[0], "definition": v[1], "population": v[2], "window": v[3],
                          "null_policy": v[4], "estimator": v[5]} for k, v in POLICY.items()])


def write_to_postgres(spark, table: pd.DataFrame) -> int:
    """analytics.required_metrics, written by Spark like the analyses (overwrite, then its key and grain)."""
    import sqlalchemy as sa

    from marketsim_m2.spark import run

    frame = spark.createDataFrame(table.astype({"number": "int64"}).replace({np.nan: None}))
    key = ("number", "metric", "run_id", "subject")
    engine = sa.create_engine(config.POSTGRES_URL)
    try:
        frame.write.jdbc(config.SPARK_JDBC_URL, "analytics.required_metrics", mode="overwrite", properties=run.WRITE_OPTIONS)
        with engine.begin() as connection:
            connection.exec_driver_sql(f"ALTER TABLE analytics.required_metrics ADD PRIMARY KEY ({', '.join(key)})")
            connection.exec_driver_sql("COMMENT ON TABLE analytics.required_metrics IS 'T22: Grain: one required metric, "
                                       "run (or ALL) and subject: its value, with its numerator and denominator where it is a rate.'")
            return connection.exec_driver_sql("SELECT count(*) FROM analytics.required_metrics").scalar()
    finally:
        engine.dispose()


# --- Metric 12: the one look at the held-out labels ----------------------------------------------------------

def _sha256(path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def score_regimes(force: bool = False) -> pd.DataFrame:
    """Precision and recall per regime of our labels (output/regime_ours.csv, T17) against the held-out labels.

    Runs once: if the score exists it refuses (exit) unless forced, which the README forbids. The fingerprints of
    the labels, of our labels and of the rule's code are recorded, so any later change to the rule shows.
    """
    if SCORE_CSV.exists() and not force:
        raise SystemExit(f"{SCORE_CSV.name} exists: metric 12 is scored once and never again (decision M2-T22-6)")
    ours = pd.read_csv(OUR_LABELS, usecols=["run_id", "trading_date", "regime"])
    truth = pd.read_csv(LABELS_FILE)  # the first and only time this file is opened
    truth = truth.rename(columns={"date": "trading_date", "regime": "truth"})
    both = ours.merge(truth[["run_id", "trading_date", "truth"]], on=["run_id", "trading_date"], how="outer", indicator=True)
    if not (both["_merge"] == "both").all():
        raise ValueError(f"{int((both['_merge'] != 'both').sum())} run-days are on one side only")
    confusion = (both.assign(n=1).pivot_table(index=["run_id", "truth"], columns="regime", values="n", aggfunc="sum",
                                               fill_value=0).reindex(columns=list(STATES), fill_value=0).reset_index())
    rows = []
    for run_id, g in [*both.groupby("run_id"), ("ALL", both)]:
        for state in STATES:
            labelled, true = g["regime"] == state, g["truth"] == state
            hits = int((labelled & true).sum())
            rows.append({"run_id": run_id, "regime": state, "days_labelled": int(labelled.sum()), "days_true": int(true.sum()),
                         "correct": hits, "precision": hits / labelled.sum() if labelled.sum() else np.nan,
                         "recall": hits / true.sum() if true.sum() else np.nan})
        rows.append({"run_id": run_id, "regime": "accuracy", "days_labelled": len(g), "days_true": len(g),
                     "correct": int((g["regime"] == g["truth"]).sum()),
                     "precision": (g["regime"] == g["truth"]).mean(), "recall": (g["regime"] == g["truth"]).mean()})
    score = pd.DataFrame(rows)
    score.to_csv(SCORE_CSV, index=False, float_format="%.6f", lineterminator="\n")
    confusion.to_csv(CONFUSION_CSV, index=False, lineterminator="\n")
    SCORE_RECORD.write_text(json.dumps({
        "scored_at_utc": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
        "labels_sha256": _sha256(LABELS_FILE), "our_labels_sha256": _sha256(OUR_LABELS),
        "rule_code_sha256": _sha256(REGIME_CODE), "run_days": len(both),
    }, indent=2) + "\n", encoding="utf-8")
    return score


def score_rows() -> pd.DataFrame:
    """Metric 12's rows for the metrics table, from the one score (empty until it is scored)."""
    if not SCORE_CSV.exists():
        return pd.DataFrame()
    score = pd.read_csv(SCORE_CSV)
    score = score[score["regime"] != "accuracy"]
    return pd.concat([
        score.assign(number=12, metric="regime_precision", subject=score["regime"], value=score["precision"],
                     numerator=score["correct"], denominator=score["days_labelled"]),
        score.assign(number=12, metric="regime_recall", subject=score["regime"], value=score["recall"],
                     numerator=score["correct"], denominator=score["days_true"]),
    ], ignore_index=True)[["number", "metric", "run_id", "subject", "value", "numerator", "denominator"]]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="T22: the twelve required metrics.")
    parser.add_argument("--score-regimes", action="store_true", help="metric 12: score our regimes, once")
    args = parser.parse_args(argv)
    pd.set_option("display.width", 220)
    pd.set_option("display.max_columns", 20)
    pd.set_option("display.max_rows", 200)
    if args.score_regimes:
        score = score_regimes()
        print(score.round(4).to_string(index=False))
        print(f"\nscored once; wrote {SCORE_CSV.name}, {CONFUSION_CSV.name} and {SCORE_RECORD.name}")
        return 0

    from marketsim_m2.spark import session

    started = time.perf_counter()
    spark = session.get_spark()
    try:
        table = compute(spark)
        table = pd.concat([table, score_rows()], ignore_index=True)
        table.to_csv(METRICS_CSV, index=False, float_format="%.17g", lineterminator="\n")
        stored = write_to_postgres(spark, table)
    finally:
        spark.stop()
    compared = compare_with_m1(table)
    compared.to_csv(M1_COMPARISON_CSV, index=False, float_format="%.17g", lineterminator="\n")
    print(table[table["run_id"].isin(["ALL", "RUN-2025A", "RUN-2025B", "RUN-2025C"]) &
                ~table["subject"].astype(str).str.match(r"^[A-Z]{4}$")].round(6).to_string(index=False))
    print(f"\nmetrics 1 to 4 against M1: {int(compared['equal_counts'].sum())} of {len(compared)} rows with equal counts, "
          f"largest value difference {compared['value_difference'].max():.1e}")
    print(f"{len(table)} rows in analytics.required_metrics ({stored}) and {METRICS_CSV.name}, "
          f"in {time.perf_counter() - started:.0f} s")
    return 0 if compared["equal_counts"].all() else 1


if __name__ == "__main__":
    sys.exit(main())
