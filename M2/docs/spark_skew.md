# Where activity concentrates, and our response in Spark (T16)

Evidence note (T25): this narrative describes the original dated T16 experiment. T24 regenerated
the linked measurements and plans; execution times and operator identifiers can differ. The latest
run context is in [workflow verification](../README.md#t24-verification).

Project overview, §3: activity is not evenly spread across symbols and runs; find out where it concentrates
and respond to it explicitly in Spark. The M2 brief (task 5) asks for "one explicit response to the documented
skew" in the analyses, and its effect in the plan of one of them (T20).

This is the documentation. The numbers come from [`marketsim_m2/spark/skew.py`](../marketsim_m2/spark/skew.py),
run on 21 November 2026 against the 4,240,455 curated bars in the lake (T11) and the warehouse (T8, T9). The
full tables are [`output/spark_skew_concentration.csv`](../output/spark_skew_concentration.csv),
[`output/spark_skew_partitions.csv`](../output/spark_skew_partitions.csv) and
[`output/spark_skew_response.csv`](../output/spark_skew_response.csv); Spark's plans, initial and final, are in
[`docs/evidence/spark_skew_plans.txt`](evidence/spark_skew_plans.txt). Notebook 04 shows every step. To measure again
(about a minute):

```sh
docker compose exec workbench python -m marketsim_m2.spark.skew
```

## Two kinds of activity

- **Rows** are Spark's work: every task reads, moves and sorts rows. A key with far more rows than the others (a
  hot key) makes one task run long while the rest wait. That is the skew that slows Spark.
- **Volume** is how much the market traded. It changes what an analysis says (a volume-weighted figure follows
  the heaviest names), not how long Spark takes.

They concentrate in different places.

## Across runs: rows and volume even, rejects not

| Run | Bars | Share of bars | Share of volume | Rejected bars | Reject rate |
|---|---:|---:|---:|---:|---:|
| RUN-2025A | 1,413,522 | 33.33 % | 33.29 % | 17,836 | 1.25 % |
| RUN-2025B | 1,413,467 | 33.33 % | 33.34 % | 11,524 | 0.81 % |
| RUN-2025C | 1,413,466 | 33.33 % | 33.36 % | 6,100 | 0.43 % |

The reject rate is rejected / (accepted + rejected) for that run's bars in `bars_1m.parquet`; 260 more bars belong
to the unknown run RUN-TEST. RUN-2025A refuses three times as many bars as RUN-2025C. This is a data-quality
finding, which S4 (T19) reports per reason. It costs Spark nothing, because rejected bars are not in the lake.

## Across securities: volume concentrates, rows do not

| Security | Bars | Share of bars | Share of volume |
|---|---:|---:|---:|
| INDEX | 143,293 | 3.38 % | **50.11 %** |
| DALN (SEC004, Energy) | 143,220 | 3.38 % | **9.36 %** |
| NOVN (SEC014, Financials) | 143,217 | 3.38 % | 4.38 % |
| XERN (SEC024, Consumer) | 143,218 | 3.38 % | 2.62 % |
| ... 23 more, each | about 143,200 | 3.38 % | 0.5 % to 2.5 % |
| YARL (SEC025), delisted 30 April | 94,138 | 2.22 % | 0.82 % |
| CELK (SEC029), listed 3 March | 96,455 | 2.27 % | 0.68 % |
| DOVV (SEC030), listed 12 May | 39,743 | 0.94 % | 0.20 % |

- **INDEX holds half the volume** because its volume is the sum of its constituents'. Counting it beside the
  companies would count every share twice.
- **DALN alone holds 9.4 %** of all volume, about 19 % of the 30 companies' volume and more than twice NOVN.
- **Rows are even.** Every security has one bar a minute while it trades. No security holds more than 3.38 % of
  the rows, and the three that hold less were not listed for the whole window. Per run and security (93 keys) the
  bars run from 13,245 (DOVV) to 47,774, median 47,740, while the volume runs from 23.5 million to 5.9 billion.

So no symbol and no run is a hot key for Spark's work. The volume concentration belongs to the analyses, not
to Spark's plan: INDEX stays out of every cross-stock sum and average (DD Appendix A), and any volume-weighted
result is read knowing that DALN dominates it.

## In Spark's partitions: few keys hash unevenly

A partition is the slice of rows one task handles. A join or a `groupBy` shuffles the rows: each one goes to
partition `hash(key) mod 4`, since `spark.sql.shuffle.partitions = 4` (T1). `repartition(4, key)` places rows
exactly as that shuffle would.

| Rows per partition | Partitions | Empty | Smallest | Largest | Largest against the mean |
|---|---:|---:|---:|---:|---:|
| as read from the lake | 8 | 0 | 123,629 | 737,280 | 1.39 |
| hashed on `run_id` | 4 | **1** | 0 | 1,413,522 | 1.33 |
| hashed on `security_id` | 4 | 0 | **716,183** | **1,336,170** | 1.26 |
| hashed on `run_id, security_id` | 4 | 0 | 938,456 | 1,172,183 | 1.11 |
| hashed on `trading_date` | 4 | 0 | 934,879 | 1,181,699 | 1.11 |

- **As read**, Spark splits the 3 files between row groups (122,880 rows each), so most partitions hold 5 or 6
  row groups and the last of each file holds less. That is even enough.
- **Three runs into four partitions** always leave one partition empty.
- **31 securities of the same size** fell 5, 10, 9 and 7 to a partition, so one task gets 1.9 times the rows of
  another. The unevenness comes from hashing few keys into few partitions, not from a hot key. A join on
  `security_id` that shuffles the bars suffers exactly this.

## The response, measured

Almost every analysis of Appendix C joins the minute bars (4.2 million rows) with a small dimension: `dim_symbol`
(31 rows), `dim_time` (390), `dim_date` (129), and from T17 our regime labels (369 run-days). The experiment
runs one such join, daily volume per run, sector and day, three ways. Each is timed as the median of 5 runs
after one warm-up. Each gives the same 2,583 rows. What each one really did is read from Spark's REST API
(the final plan, and the rows and bytes written by every shuffle).

| Variant | Join Spark ran | Shuffles | Rows shuffled | Bytes shuffled | Median (min–max) |
|---|---|---:|---:|---:|---:|
| adaptive execution off | SortMergeJoin | 3 | 4,247,497 | 23.7 MB | 3.71 s (3.07–4.55) |
| Spark's default (adaptive on) | BroadcastHashJoin, chosen while running | 3 | 4,243,865 | 23.6 MB | 1.99 s (1.69–2.22) |
| **explicit `broadcast()` (ours)** | BroadcastHashJoin, planned | **1** | **5,593** | **0.06 MB** | **1.43 s (1.19–1.85)** |

Why the default is not enough:

1. Spark broadcasts a side on its own only when it knows that side is under 10 MB
   (`spark.sql.autoBroadcastJoinThreshold`). It knows a Parquet file's size, but not the size of a JDBC query,
   so it assumes the dimension is huge. Its plan (`explain()`) is a **sort-merge join**: shuffle both sides on
   `security_id`, sort, merge.
2. Adaptive query execution re-plans while running. Once it has read `dim_symbol` and seen 31 rows, it switches
   to a **broadcast join**. But by then the bars' shuffle stage has run. All 4,240,455 bars, 258.8 MiB in
   memory, were already hashed into the uneven `security_id` partitions above. Adaptive execution saved the
   sort, not the shuffle.
3. With an explicit `broadcast()` hint, the first plan is already a broadcast join. Each task joins the bars it
   read with its own copy of the 31 rows, and only the partial daily sums are shuffled: 0.13 % of the rows and
   0.3 % of the bytes of the default. It is the fastest of the three in every run we made.

Timings on this laptop vary from run to run (the whole stack shares 3 GB of memory; earlier runs gave 1.1 to
1.4 s for ours and 1.9 to 2.2 s for the default), but the order never changed. The rows and bytes moved are
exact and do not vary.

## Our response, for T17 to T23

1. **Every dimension is broadcast explicitly** (`F.broadcast(...)`, or the `BROADCAST` hint in Spark SQL)
   wherever it is joined with the minute or daily bars: `dim_symbol`, `symbol_version`, `dim_time`, `dim_date`
   and the regime labels. The bars never move to meet a dimension (decision M2-T16-4).
2. **Adaptive execution stays on**, with its skew join and partition coalescing, as the safety net for the
   shuffles we cannot avoid (a `groupBy`, a window). It is Spark 4's default (M2-T16-5).
3. **Where minute bars must be shuffled per company**, the key is `run_id, security_id`, never `security_id` or
   `run_id` alone: 1.11 times the mean against 1.26 and 1.33, and no empty partition (M2-T16-6).
4. **The volume concentration is handled in the analyses**: INDEX out of cross-stock figures, DALN's weight
   stated where a result is volume-weighted (M2-T16-7).

T20 prints the plan of one analysis with and without this response and explains it, as the brief asks.
