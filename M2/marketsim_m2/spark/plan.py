"""T20: Spark's physical plan for one analysis, S3, with and without our response to the skew (M2-T16-4).

S3 (correlation within and across sectors, calm against stressed) is the analysis with the most joins and
shuffles: the minute bars become daily bars (A1, joined with dim_symbol), the daily returns are joined with each
company's sector that day (symbol_version) and our regimes, then with themselves for every pair. It is planned
twice from the same SQL and DataFrame code:

- **before**: no broadcast hint anywhere, so Spark plans from what it knows; it cannot size a JDBC table;
- **after**: our response, every dimension broadcast (`F.broadcast` in A1, `/*+ BROADCAST */` hints in S3).

A1 is not cached here, so the plan shows the scan of the lake. For each, `explain(mode="formatted")` is saved
(docs/evidence/explain_before.txt, explain_after.txt) with the plan Spark really ran, read back from its REST API,
and both are run and timed (median of 5 after one warm-up). docs/report.md#spark-analyses-and-plan explains the plans.

    docker compose exec workbench python -m marketsim_m2.spark.plan
"""
import argparse
import contextlib
import io
import re
import statistics
import sys
import time
from collections import Counter

import pandas as pd

from marketsim_m2 import config
from marketsim_m2.spark import analyses_df, analyses_sql, session, skew

EVIDENCE = config.DOCS_DIR / "evidence"
FILES = {"before": EVIDENCE / "explain_before.txt", "after": EVIDENCE / "explain_after.txt"}
MEASURED_CSV = config.OUTPUT_DIR / "spark_plan_effect.csv"
REPEATS = 5
HINT = re.compile(r"/\*\+[^*]*\*/")


def s3(spark, data: dict, response: bool):
    """S3 as a DataFrame, with or without the broadcast response; nothing runs yet.

    Spark's cache is cleared first: T18's build caches A1, and a cached A1 would replace its steps (and its join
    with dim_symbol) in both plans, so they would no longer start from the lake.
    """
    spark.catalog.clearCache()
    daily = analyses_df.daily_ohlcv(data, broadcast=response)
    analyses_sql.register_views(spark, data, daily, analyses_df.volatility_memory(daily, data))
    pairs = analyses_sql.PAIRS if response else HINT.sub("", analyses_sql.PAIRS)
    spark.sql(pairs).createOrReplaceTempView("pair_regime_correlation")
    return spark.sql(analyses_sql.S3)


def formatted(frame) -> str:
    """explain(mode="formatted"): the plan Spark makes before running, its steps numbered."""
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        frame.explain(mode="formatted")
    return buffer.getvalue()


def operators(plan: str) -> Counter:
    """How many of each operator a plan's tree holds (its first block, one numbered operator per line)."""
    tree = plan.split("\n\n\n")[0]
    names = [re.search(r"[A-Z][A-Za-z]+", line.split("- ")[-1]).group(0)
             for line in tree.splitlines() if re.search(r"\(\d+\)\s*$", line)]
    return Counter(names)


def measure(spark, frame, repeats: int = REPEATS) -> dict:
    """Run the query: one warm-up, then `repeats` timed runs; read what the last one did from the REST API."""
    answer = frame.toPandas().sort_values(["run_id", "regime", "relation"]).reset_index(drop=True)
    seconds = []
    for _ in range(repeats):
        before = max((e["id"] for e in skew._executions()), default=-1)
        started = time.perf_counter()
        frame.collect()
        seconds.append(time.perf_counter() - started)
    executions = [e for e in skew._executions() if e["id"] > before]
    ran = skew.what_ran(executions)
    final = ran.pop("plan").split("+- == Initial Plan ==")[0]
    joins = Counter(re.findall(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin)", final))
    return {"answer": answer, "final_plan": final, "joins_run": dict(joins), **ran,
            "median_seconds": round(statistics.median(seconds), 3), "min_seconds": round(min(seconds), 3),
            "max_seconds": round(max(seconds), 3), "timed_runs": repeats}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="T20: S3's physical plan with and without the broadcast response.")
    parser.add_argument("--repeats", type=int, default=REPEATS)
    args = parser.parse_args(argv)
    spark = session.get_spark()
    rows, answers = [], {}
    try:
        data = analyses_df.inputs(spark)
        for name, response in (("before", False), ("after", True)):
            frame = s3(spark, data, response)
            plan = formatted(frame)
            measured = measure(spark, frame, args.repeats)
            answers[name] = measured.pop("answer")
            final = measured.pop("final_plan")
            FILES[name].write_text(
                f"S3 {'with' if response else 'without'} the broadcast response (T20). Spark 4.2.1, "
                f"spark.sql.shuffle.partitions = {spark.conf.get('spark.sql.shuffle.partitions')}, adaptive execution on.\n\n"
                "===== explain(mode=\"formatted\"): the plan Spark makes before running =====\n\n"
                f"{plan}\n"
                "===== the plan Spark actually ran (adaptive execution's final plan, from the Spark UI's REST API) =====\n\n"
                f"{final}\n", encoding="utf-8")
            planned = operators(plan)
            rows.append({"variant": name, "broadcast_response": response,
                         "planned_sort_merge_joins": planned.get("SortMergeJoin", 0),
                         "planned_broadcast_hash_joins": planned.get("BroadcastHashJoin", 0),
                         "planned_exchanges": planned.get("Exchange", 0),
                         "planned_sorts": planned.get("Sort", 0), "planned_broadcast_exchanges": planned.get("BroadcastExchange", 0),
                         **{k: v for k, v in measured.items() if k not in ("joins_run", "join_run")},
                         "joins_run": "; ".join(f"{k} x{v}" for k, v in sorted(measured["joins_run"].items()))})
            print(f"{name}: planned {dict(planned)}; ran {measured['joins_run']}; "
                  f"{measured['rows_shuffled']:,} rows shuffled; median {measured['median_seconds']} s", flush=True)
    finally:
        spark.stop()
    before, after = answers["before"], answers["after"]
    counts = ["run_id", "regime", "relation", "pairs", "min_days", "max_days"]
    largest = (before[["mean_correlation", "median_correlation"]] - after[["mean_correlation", "median_correlation"]]).abs().max().max()
    if not before[counts].equals(after[counts]) or largest > 1e-12:
        print(f"the two plans gave different answers (largest difference {largest})")
        return 1
    table = pd.DataFrame(rows)
    table.to_csv(MEASURED_CSV, index=False, lineterminator="\n")
    print(f"same {len(after)} rows both ways (correlations within {largest:.1e}, the order of additions); wrote {FILES['before'].name}, {FILES['after'].name}, {MEASURED_CSV.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
