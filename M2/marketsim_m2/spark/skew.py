"""T16: where activity concentrates across runs and symbols, measured in Spark, and our response to it.

The overview says activity is not evenly spread across symbols and runs, and asks us to find where it
concentrates and respond to it explicitly in Spark. Three measurements, then one experiment:

1. concentration: rows (Spark's work) and volume (the market's activity) per run, per security and per
   run and security; rejected bars per run.
2. partitions: how many rows each Spark partition holds as the lake is read, and after the rows are
   hashed on each key an analysis groups or joins on (spark.sql.shuffle.partitions = 4, T1).
3. response: one join every analysis makes (the minute bars with dim_symbol, then daily volume per run,
   sector and day), run three ways: adaptive execution off, Spark's default, and our response, an
   explicit broadcast of the dimension. Each is timed (median of 5 runs after one warm-up, as T11), and
   Spark's own REST API reports the plan it really ran and how many rows and bytes it shuffled.

    docker compose exec workbench python -m marketsim_m2.spark.skew

writes output/spark_skew_concentration.csv, output/spark_skew_partitions.csv, output/spark_skew_response.csv
and docs/evidence/spark_skew_plans.txt; docs/report.md#spark-analyses-and-plan explains them (decisions M2-T16-3 to M2-T16-7).
"""
import argparse
import json
import re
import statistics
import sys
import time
import urllib.request
from collections import Counter

import pandas as pd

from marketsim_m2 import config
from marketsim_m2.spark import session

CONCENTRATION_CSV = config.OUTPUT_DIR / "spark_skew_concentration.csv"
PARTITIONS_CSV = config.OUTPUT_DIR / "spark_skew_partitions.csv"
RESPONSE_CSV = config.OUTPUT_DIR / "spark_skew_response.csv"
PLANS_TXT = config.DOCS_DIR / "evidence" / "spark_skew_plans.txt"
REPEATS = 5  # timed runs per variant, after one warm-up run (decision M2-T11-5)
BATCH_FILE = "bars_1m.parquet"  # rejected bars of the batch; the stream's rejects are T13's

# The keys the analyses of Appendix C group or join the minute bars on.
SHUFFLE_KEYS = (("run_id",), ("security_id",), ("run_id", "security_id"), ("trading_date",))

# The experiment: the same query three ways. Each variant is the settings it changes and whether the
# dimension carries an explicit broadcast() hint.
VARIANTS = (
    ("adaptive execution off", {"spark.sql.adaptive.enabled": "false"}, False),
    ("Spark's default", {}, False),
    ("explicit broadcast (our response)", {}, True),
)


# --- 1. Where the rows and the volume are -------------------------------------------------------

def concentration(bars, dims, rejects) -> pd.DataFrame:
    """Rows and volume per run, per security and per run and security, each with its share of the total.

    Rows are what Spark works through; volume is how much the market traded. Rejected bars (the batch file's,
    with a known run) are counted per run, with their rate among the bars received for that run.
    """
    from pyspark.sql import functions as F

    totals = bars.agg(F.count("*").alias("rows"), F.sum("volume").alias("volume")).first()
    symbols = dims["dim_symbol"].select("security_id", "ticker", "sector", "is_index").toPandas()

    def measured(keys):
        table = (bars.groupBy(*keys).agg(F.count("*").alias("rows"), F.sum("volume").alias("volume"))
                 .toPandas())
        table["row_share"] = table["rows"] / totals["rows"]
        table["volume_share"] = table["volume"] / totals["volume"]
        return table

    per_run = measured(["run_id"])
    rejected = (rejects.where(F.col("source_file") == BATCH_FILE).groupBy("run_id").count()
                .toPandas().rename(columns={"count": "rejected"}))
    per_run = per_run.merge(rejected, on="run_id", how="left")
    per_run["rejected"] = per_run["rejected"].fillna(0).astype("Int64")
    per_run["reject_rate"] = per_run["rejected"] / (per_run["rows"] + per_run["rejected"])
    per_run.insert(0, "scope", "run")

    per_security = measured(["security_id"]).merge(symbols, on="security_id", how="left")
    per_security.insert(0, "scope", "security")

    per_pair = measured(["run_id", "security_id"]).merge(symbols, on="security_id", how="left")
    per_pair.insert(0, "scope", "run and security")

    columns = ["scope", "run_id", "security_id", "ticker", "sector", "is_index", "rows", "row_share",
               "volume", "volume_share", "rejected", "reject_rate"]
    table = pd.concat([per_run, per_security, per_pair], ignore_index=True).reindex(columns=columns)
    # Runs in their order; securities, and runs and securities, from the most traded down.
    order = {"run": 0, "security": 1, "run and security": 2}
    table["_order"] = table["scope"].map(order)
    table["_volume"] = table["volume"].where(table["scope"] != "run", 0)
    return (table.sort_values(["_order", "_volume", "run_id"], ascending=[True, False, True])
            .drop(columns=["_order", "_volume"]).reset_index(drop=True))


# --- 2. Where the rows land in Spark's partitions -------------------------------------------------

def partitions(spark, bars) -> pd.DataFrame:
    """Rows per Spark partition: as the lake is read, and after hashing on each key of SHUFFLE_KEYS.

    repartition(n, key) places rows exactly as the Exchange of a join or a groupBy on that key does (the
    same hash, modulo spark.sql.shuffle.partitions), so it shows how evenly that shuffle would spread them.
    """
    from pyspark.sql import functions as F

    n = int(spark.conf.get("spark.sql.shuffle.partitions"))
    tables = []

    def counted(frame, layout, keys):
        table = (frame.groupBy(F.spark_partition_id().alias("partition"))
                 .agg(F.count("*").alias("rows"), F.countDistinct(*keys).alias("keys"))
                 .toPandas())
        everything = pd.DataFrame({"partition": range(table["partition"].max() + 1 if layout == "as read" else n)})
        table = everything.merge(table, on="partition", how="left").fillna({"rows": 0, "keys": 0})
        table.insert(0, "layout", layout)
        return table

    tables.append(counted(bars, "as read", ["run_id", "security_id"]))
    for keys in SHUFFLE_KEYS:
        tables.append(counted(bars.repartition(n, *keys), f"hashed on {', '.join(keys)}", list(keys)))
    table = pd.concat(tables, ignore_index=True)
    table[["rows", "keys"]] = table[["rows", "keys"]].astype("int64")
    table["share"] = table["rows"] / table.groupby("layout")["rows"].transform("sum")
    return table


def imbalance(table: pd.DataFrame) -> pd.DataFrame:
    """Per layout: partitions, empty ones, the largest and smallest, and the largest against the mean."""
    rows = table.groupby("layout", sort=False)["rows"]
    return pd.DataFrame({
        "partitions": rows.size(),
        "empty": rows.apply(lambda r: int((r == 0).sum())),
        "smallest": rows.min(),
        "largest": rows.max(),
        "largest_vs_mean": rows.max() / rows.mean(),
    }).reset_index()


# --- 3. The response, measured --------------------------------------------------------------------

def daily_volume_by_sector(bars, dim_symbol, hint: bool):
    """The join every analysis makes: minute bars with a small dimension, then a daily aggregate."""
    from pyspark.sql import functions as F

    symbols = dim_symbol.select("security_id", "sector")
    if hint:
        symbols = F.broadcast(symbols)
    return (bars.join(symbols, "security_id")
            .groupBy("run_id", "sector", "trading_date")
            .agg(F.sum("volume").alias("volume")))


def _rest(path: str):
    with urllib.request.urlopen(config.SPARK_UI_URL + "/api/v1" + path, timeout=30) as reply:
        return json.load(reply)


def _executions() -> list:
    """Every SQL execution of the Spark Connect server so far, with its plans and metrics."""
    app = _rest("/applications")[0]["id"]
    return _rest(f"/applications/{app}/sql?details=true&planDescription=true&offset=0&length=100000")


_UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}


def _metric_total(value: str) -> float:
    """A metric as the REST API writes it ('4,240,455', '22.5 MiB', or 'total (min, med, max ...)\\n22.5 MiB (...)')."""
    text = value.split("\n")[-1].split(" (")[0].strip()
    number, _, unit = text.partition(" ")
    return float(number.replace(",", "")) * _UNITS.get(unit, 1)


def _per_task(value: str) -> str:
    """The '(min, med, max)' part of a per-task metric, as written, or '' for a single value."""
    match = re.search(r"\((\S+ \S+), (\S+ \S+), (\S+ \S+)", value.split("\n")[-1])
    return f"{match.group(1)} / {match.group(2)} / {match.group(3)}" if match else ""


def what_ran(executions: list) -> dict:
    """From Spark's own record of one query: the join it ran, the rows and bytes it shuffled, its largest shuffle."""
    plan = "\n".join(e.get("planDescription", "") for e in executions)
    final = plan.split("+- == Initial Plan ==")[0]
    join = next((name for name in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin") if name in final), "")
    exchanges = [{m["name"]: m["value"] for m in node["metrics"]}
                 for e in executions for node in e["nodes"] if node["nodeName"] == "Exchange"]
    records = [_metric_total(x.get("shuffle records written", "0")) for x in exchanges]
    largest = exchanges[records.index(max(records))] if exchanges else {}
    return {
        "join_run": join,
        "shuffles": len(exchanges),
        "rows_shuffled": int(sum(records)),
        "bytes_shuffled": int(sum(_metric_total(x.get("shuffle bytes written", "0")) for x in exchanges)),
        "largest_shuffle_rows": int(max(records)) if records else 0,
        "largest_shuffle_size_in_memory": largest.get("data size", "").split("\n")[-1].split(" (")[0],
        "largest_shuffle_min_med_max_per_task": _per_task(largest.get("data size", "")),
        "plan": plan,
    }


def response(spark, bars, dims, repeats: int = REPEATS) -> tuple[pd.DataFrame, str]:
    """Run the join of daily_volume_by_sector in every variant; time it and read back what Spark did."""
    rows, plans = [], []
    expected = None
    for name, settings, hint in VARIANTS:
        saved = {key: spark.conf.get(key) for key in settings}
        for key, value in settings.items():
            spark.conf.set(key, value)
        try:
            query = daily_volume_by_sector(bars, dims["dim_symbol"], hint)
            answer = Counter(tuple(r) for r in query.collect())  # warm-up, and the answer every variant must give
            if expected is None:
                expected = answer
            if answer != expected:
                raise AssertionError(f"{name}: a different answer from the other variants")
            seconds = []
            for _ in range(repeats):
                before = max((e["id"] for e in _executions()), default=-1)
                started = time.perf_counter()
                query.collect()
                seconds.append(time.perf_counter() - started)
            ran = what_ran([e for e in _executions() if e["id"] > before])
        finally:
            for key, value in saved.items():
                spark.conf.set(key, value)
        plans.append(f"===== {name} =====\n{ran.pop('plan')}")
        rows.append({"variant": name, "settings": json.dumps(settings) if settings else "",
                     "broadcast_hint": hint, "result_rows": sum(answer.values()), **ran,
                     "median_seconds": round(statistics.median(seconds), 3),
                     "min_seconds": round(min(seconds), 3), "max_seconds": round(max(seconds), 3),
                     "timed_runs": repeats})
    return pd.DataFrame(rows), "\n\n".join(plans)


# --- The command ------------------------------------------------------------------------------------

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="T16: measure where activity concentrates, and the response.")
    parser.add_argument("--repeats", type=int, default=REPEATS, help="timed runs per variant (default 5)")
    args = parser.parse_args(argv)
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 20)

    spark = session.get_spark()
    try:
        started = time.perf_counter()
        bars = session.read_bars(spark)
        dims = session.read_dimensions(spark)
        counted = bars.count()
        if counted != session.BAR_ROWS:
            print(f"the lake holds {counted:,} bars, not {session.BAR_ROWS:,}: run the pipeline first")
            return 1
        print(f"Spark reads {counted:,} bars from {session.LAKE} and "
              + ", ".join(f"{name} {frame.count()}" for name, frame in dims.items()) + " over JDBC")

        table = concentration(bars, dims, session.read_rejects(spark))
        table.to_csv(CONCENTRATION_CSV, index=False, float_format="%.6f", lineterminator="\n")
        print("\nper run:\n" + table[table["scope"] == "run"].drop(
            columns=["scope", "security_id", "ticker", "sector", "is_index"]).to_string(index=False))
        top = table[table["scope"] == "security"].head(5)
        print("\nlargest volume per security:\n" + top[["ticker", "rows", "row_share", "volume_share"]].to_string(index=False))

        spread = partitions(spark, bars)
        spread.to_csv(PARTITIONS_CSV, index=False, float_format="%.6f", lineterminator="\n")
        print("\nrows per Spark partition:\n" + imbalance(spread).to_string(index=False))

        measured, plans = response(spark, bars, dims, args.repeats)
        measured.to_csv(RESPONSE_CSV, index=False, lineterminator="\n")
        PLANS_TXT.write_text(plans + "\n", encoding="utf-8")
        print("\nthe join three ways:\n" + measured[["variant", "join_run", "shuffles", "rows_shuffled",
                                                    "bytes_shuffled", "median_seconds"]].to_string(index=False))
        print(f"\nT16 measured in {time.perf_counter() - started:.0f} s; wrote {CONCENTRATION_CSV.name}, "
              f"{PARTITIONS_CSV.name}, {RESPONSE_CSV.name} and {PLANS_TXT.name}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
