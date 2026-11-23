# Spark's physical plan for S3, explained (T20)

Evidence note (T25): this explanation retains the original T20 experiment. T24 regenerated the
linked before/after plans and measurements; execution identifiers and timings can differ from
examples below. See [workflow verification](../README.md#t24-verification) for the latest run context.

M2 brief, task 5: print the physical plan with `explain()` for one analysis and explain it in a short paragraph:
what is scanned, how the join is executed, where the shuffles are, and what the skew response changed.

The analysis is **S3**, correlation within and across sectors on calm against stressed days (T19). Running from the
minute bars to the final averages, it has the most joins and shuffles of the ten. It was planned twice from the
same code by [`marketsim_m2/spark/plan.py`](../marketsim_m2/spark/plan.py):
- **before:** every broadcast hint removed;
- **after:** with our response from T16, every dimension broadcast (decision M2-T16-4).

The full plans, `explain(mode="formatted")` followed by the plan adaptive execution really ran, are in
[`evidence/explain_before.txt`](evidence/explain_before.txt) and
[`evidence/explain_after.txt`](evidence/explain_after.txt). The numbers in brackets below are the operators' numbers
in the *after* file. The measurements are in [`../output/spark_plan_effect.csv`](../output/spark_plan_effect.csv).
To repeat (about two minutes):

```sh
docker compose exec workbench python -m marketsim_m2.spark.plan
```

## The paragraph

Spark **scans** the Parquet lake four times in the plan (1, 25, 55, 79), once per side of the self-join in each
of the two halves of S3's `UNION ALL` (relation within or across, and all). When it runs, it reads the lake only
once: the other three are fed from the same shuffle (`ReusedExchange`). Each scan reads only the 5 of the lake's 20
columns that S3 needs (`ReadSchema`), and all three run folders: nothing filters a run, so `PartitionFilters` is
only `isnotnull(run_id)`. It also scans three small PostgreSQL tables over JDBC, four times each:
- `dim_symbol` (11): the filter `NOT is_index` is pushed into PostgreSQL's own query (`External engine query`);
- `symbol_version` (15);
- `dw.regime_ours` (19).

Before any shuffle, a partial aggregation (3) turns each partition's 4.2 million minute bars into one row per run,
company and day. So the first **shuffle**, `Exchange` (4), hashed on run, security and date, moves about 10,900
rows, not millions. Then the plan shuffles at these points:
- (6), on run and security, for the window that lags yesterday's close (7, 8);
- (23), on run and date, to bring every company's return of one day together for the self-join;
- (52), on the pair's key, to finish each pair's correlation;
- (111), on run, regime and relation, for the final averages and `percentile_approx` (112).

The **joins** with the three dimensions are **broadcast hash joins**: each small table is collected once and copied
to every task, and each task joins the daily rows it already holds, with no shuffle and no sort:
- with `dim_symbol` (13), on the security;
- with `symbol_version` (17), on the security, plus the date-range condition that picks the sector valid that day;
- with the regimes (21), on run and date.

The **self-join** of the returns (49), on run and date with `security_a < security_b`, is planned as a
**sort-merge join**: both sides are big as far as the planner knows, so both are shuffled (23) and sorted (24). At
run time adaptive execution sees that one side holds only about 10,500 rows (874 KiB) and turns it into a broadcast
join too.

**What the response changed:** without the hints, Spark cannot size a JDBC table, so it planned all 14 joins as
sort-merge joins. That meant 31 shuffles and 24 sorts in the plan, and every dimension shuffled and sorted before
being joined (operators 14, 19 and 26 in the *before* file). With the response, the plan has 12 broadcast joins, 2
sort-merge joins (the self-joins), 15 shuffles and 8 sorts. When run, adaptive execution rescued the plan without
hints too: it shuffled the three dimensions (30, 34 and 369 rows), saw how small they were, and switched every join
to broadcast. So the measured cost of not responding is five extra shuffle stages and exactly 836 extra rows
shuffled (72,223 against 71,387). Time does not change measurably: across four measurements the faster variant
alternated (the committed run: 2.07 s before, 2.32 s after, median of 5). The response matters for S3's plan, not
its time, because every join here meets **daily** rows, about 10,900, after the aggregation. It matters for time
where a dimension meets the **minute** bars: T16 measured that join shuffling 4,240,455 rows without it and 5,593
with it (1.99 s against 1.43 s).

## The two plans side by side

| | Before (no hints) | After (our response) |
|---|---:|---:|
| Planned joins | 14 sort-merge | 12 broadcast hash, 2 sort-merge |
| Planned shuffles (`Exchange`) | 31 | 15 |
| Planned sorts | 24 | 8 |
| Broadcast exchanges | 0 | 12 |
| Joins actually run (adaptive execution) | 14 broadcast hash | 14 broadcast hash |
| Shuffle stages actually run | 17 | 12 |
| Rows shuffled | 72,223 | 71,387 |
| Bytes shuffled | 1,324,221 | 1,316,556 |
| Median time, 5 runs | 2.07 s | 2.32 s |
| Result | 27 rows | the same 27 rows |

## Reading the plan, step by step

One half of the `UNION ALL` (operators 1 to 54 of the *after* file):

1. **Scan parquet** (1) reads `security_id`, `trading_date`, `minute_of_session`, `close` and `adj_factor` from
   `/opt/m2/data/lake/canonical_bars`. `run_id` comes from the folder names. `PushedFilters: IsNotNull(security_id)`
   lets Parquet skip nothing here, because every bar has a security.
2. **HashAggregate** (3) is the partial A1: per run, security and day, `max_by(close, minute)` and `min(adj_factor)`,
   computed where the rows are. The optimizer dropped A1's other columns (open, high, low, volume, bars), which S3
   never uses. **Exchange** (4) hashes the partial rows on run, security and date into 4 partitions
   (`spark.sql.shuffle.partitions`, T1), and **HashAggregate** (5) finishes them.
3. **Exchange** (6) on run and security, then **Sort** (7) and **Window** (8): `lag(adj_close)` over each company's
   days gives the daily log return. **Filter** (9) keeps days with a return.
4. **Scan JDBC** of `dim_symbol` (11), **BroadcastExchange** (12) and **BroadcastHashJoin** (13) keep the companies
   (the optimizer moved the `NOT is_index` test of S3 into the scan). (15, 16, 17) attach the sector valid that day
   from `symbol_version`; (19, 20, 21) attach our regime.
5. **Exchange** (23) on run and date, then **Sort** (24). The other side of the self-join is the same steps (25 to
   48). **SortMergeJoin** (49) pairs every two companies of a day, `security_a < security_b`.
6. **HashAggregate** (51) partial `count` and `corr` per run, regime, pair and relation; **Exchange** (52);
   **HashAggregate** (53); **Filter** (54) keeps pairs with at least 10 common days.

The other half (55 to 108) is the same, with the relation `all`. **Union** (109), then **ObjectHashAggregate**
(110, 112) with **Exchange** (111): pairs, minimum and maximum days, mean correlation and `percentile_approx` per run,
regime and relation. **AdaptiveSparkPlan** (113) is the wrapper that lets Spark re-plan between stages.

In the plan that ran, ten `ReusedExchange` steps show that Spark read the lake and built the daily rows once, and
fed all four uses (both sides, both halves) from that one shuffle; the dimensions' broadcasts are reused the same
way. The `AQEShuffleRead ... coalesced` steps merged the 4 shuffle partitions of small stages into fewer.
