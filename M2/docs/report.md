# MarketSim M2 results

On 27 November 2026 a fresh clone with an empty database ran `docker compose up --build`, and all
fourteen workflow stages passed in **16 minutes 51 seconds**; the final run, with the last fixes, passed
in **17 minutes 33 seconds** ([stage status](../output/workflow_status.json)). All **224 tests** pass,
none skipped, including the live Kafka tests. The run produces **388 metric rows**, **28 independent
Spark checks** all passing, both deliberate input failures stopping as intended, and certification of
**4/5 for RUN-2025A, 3/5 for RUN-2025B and 4/5 for RUN-2025C**. No implementation finding remains open:
see the [findings](data_quality_findings.md) and the README's verification section.

## Pipeline and contracts

The batch stages are catalogue → record checks → DuckDB flattening → curation → dimensions →
facts → aggregates → Parquet. Pydantic checks source structure before cleaning; Pandera checks
table types, price/range rules, uniqueness, references, freshness and accounting between zones.
Record failures retain source position, original payload and exactly one enum reason. Bad
reference files or broken whole-file structures halt because downstream rows depend on them.

M2 calls M1's cleaning functions and compares the rebuilt flattened and curated tables with
M1's saved results. Rejected events are filtered before either downstream parser sees their
fields. DuckDB flattens runs and events with declared types. The nine-file catalogue records
path, format, size, SHA-256, record count and first ingestion time; warehouse foreign keys
preserve the link to the source. The [dictionary](data_dictionary.md) explains the model and choices.

| Population | Accepted | Rejected |
|---|---:|---:|
| Batch minute bars | 4,240,455 | 35,720 |
| Batch events | 59 | 3 |
| Normal July stream | 1,671 | 142 |

Combined warehouse totals are **4,242,126 minute bars**, **35,865 rejects** and **10,926 daily bars**.
The door quarantined no supplied batch records; the batch rejections come from cleaning.
The [warehouse read-back](../output/warehouse_checks.csv) matches the loaded batch values.
The [run-twice test](../tests/test_idempotent_load.py) checks counts, checksums, rollback and
preservation of existing stream rows.
The pipeline now performs dimension read-back, fact/zone validation and aggregate/M1 comparisons
inside each stage's write transaction. Regression tests inject late failures and verify rollback.

The [broken-input rerun](evidence/broken_input_rerun.json) completes both demonstrations with
Docker allocated 8 GB: the missing `close` column stops at the door, and the planted late receipt
stops at the curated freshness check. Both exit 1 with the expected diagnostic; the latter names
RUN-2025C, SEC002 and source row 2,920,589. Production warehouse checksums and output files are
unchanged. [Failure log](evidence/failing_run.txt). The original `-9` is preserved in the
[OOM investigation](evidence/oom_investigation.json). The wrapper now checks this itself: each run
must exit 1 with the contract message that should stop it, otherwise the wrapper exits 1 and the
workflow stops, so a killed run can no longer pass as a demonstration.

## Storage benchmark

The lake is **zstd Parquet partitioned by run**. DuckDB checks the same 4,240,455 rows and a
whole-row fingerprint in every layout, and checks that each query returns the same answer.
The timings below come from the final workflow run of 27 November (Windows host, Docker Desktop):
medians of five runs after one warm-up, on the `M2/data` folder shared into Docker, where Spark
reads the lake. Queries cover one run's daily OHLCV, March, one ticker and a full scan. They are
machine-specific; [the CSV](../output/storage_benchmark.csv) holds both disks of every run.

| Layout | Files | MB | One run, seconds | March, seconds | One ticker, seconds | Full scan, seconds |
|---|---:|---:|---:|---:|---:|---:|
| CSV | 1 | 902.6 | 4.645 | 4.756 | 4.784 | 4.563 |
| Parquet, snappy | 1 | 181.7 | 0.286 | 0.084 | 0.068 | 0.082 |
| Parquet, zstd | 1 | 84.6 | 0.258 | 0.106 | 0.068 | 0.076 |
| **Parquet by run** | **3** | **84.7** | **0.118** | **0.108** | **0.095** | **0.124** |
| By run and month | 18 | 84.8 | 0.309 | 0.182 | 0.358 | 0.326 |
| By run and day | 369 | 82.1 | 3.677 | 3.341 | 5.242 | 4.415 |

**What the partition key did to the file count:** 3 files by run, 18 by run and month, 369 by run
and day. By-run Q1 reads **one of three files**; month partitioning reads six of eighteen and day
partitioning 123 of 369. Smaller files add directory, open and footer costs, so finer keys made
every query slower here. By-run is fastest for Q1 and the best partitioned layout on this shared
disk, at about one tenth of the CSV's size. On the container's own Linux disk the day layout takes
only 0.021–0.050 seconds per query, which shows how much of its cost comes from the shared folder.
These results support three useful partitions rather than hundreds of tiny files. [Full benchmark](../output/storage_benchmark.csv),
[DuckDB queries](../marketsim_m2/storage.py), [plans](evidence/storage_plans.txt).

## Streaming and late data

The producer appends 1,813 data messages and three partition end markers to `marketsim.bars`;
curated and rejected topics are keyed by ticker. It preserves source order and malformed text.
Replay now defaults to **100 data messages/second**, with a monotonic wait of 10 ms between sends;
`--rate 10` selects a slower demonstration. Backpressure and scheduling can lengthen the replay;
delayed records never trigger catch-up bursts. Original event timestamps remain unchanged.
After the recorded full workflow, all **20 focused producer/workflow tests** passed, including a
temporary-topic live replay in **20.276 seconds**. All 1,813 data payloads, keys and source positions,
plus three end markers, were verified. [Pacing evidence](evidence/replay_pacing.json).
The subsequent [Kafka-only rerun](evidence/kafka_rerun.json) passed replay/both consumers,
late-start and watermark stages. Both modes retain 1,671 accepted and 142 rejected records,
with 360 optional windows; warehouse fact counts/checksums and saved metric files are unchanged.

The consumer validates each message, then applies M1's business rules and earliest-receipt
deduplication. It buffers one finite session until all three matching end markers. One database
transaction upserts facts and saves exact output decisions; a subsequent Kafka transaction
publishes both output topics and commits input offsets. After interruption between those steps,
the journal supplies the same outputs on retry. Consumers of outputs use `read_committed`.
This supports recovery without an atomic transaction spanning PostgreSQL and Kafka.

The [late-start experiment](evidence/late_start.json) finishes production before any consumer
group exists. **What `auto_offset_reset` did:** a group with no committed offset starts where that
setting says. On the finished topic, a new group with `earliest` read all **1,816** retained messages
(1,813 bars and three end markers); a new group with `latest`, Kafka's default, read **none**, because
nothing arrived after it joined. Our consumer therefore sets `earliest`: started late, it read every
message, 1,671 accepted and 142 rejected, and committed its offsets only after the database write.
A restart resumes from those committed offsets, adds no outputs and changes no facts. This proves
late consumption while records remain retained, not recovery after retention expiry or broker loss.

The optional watermark tracks maximum valid event time per run/ticker minus 60 seconds.
An otherwise accepted record strictly older than the cutoff is rejected; equality is allowed.
Five-minute UTC windows include their start, exclude their end, and aggregate accepted bars only.
They finalize at session completion; rejected late bars do not update them. The original replay
has no watermark rejects and produces **360 windows**. A separate experiment delivers ASTR
09:31 after 09:35: it rejects that one bar and produces volumes **15,464 and 5,130** from the
other three. [Delayed-record proof](evidence/watermark.json),
[full-replay proof](evidence/watermark_full_replay.json).

## Spark analyses and plan

Five DataFrame analyses and five SQL analyses are persisted as named `analytics` tables;
the [dictionary](data_dictionary.md#analytics-tables) lists their grain and outputs. S3 joins
daily returns, dated symbol sectors and our regime labels before pairing companies. The
regime classifier uses index-versus-company volatility and the run's transition matrix without
reading held-out labels. Its one-time score is **368/369 correct run-days**; see [metrics](metrics.md).

**Skew response.** Runs have almost equal bar counts; volume concentration is different from row
skew. INDEX accounts for 50.11% of supplied volume and is excluded from cross-company averages.
Hashing securities into four partitions produces 716,183–1,336,170 rows. We explicitly broadcast
small dimensions to avoid that minute-bar shuffle, retain adaptive execution, and use run/security
keys when a company-level shuffle is necessary. In the final run the default joins shuffle 4,243,865
rows in 0.852 seconds; explicit broadcast shuffles 10,392 in 0.474 seconds, with identical results.
The broadcast count is the partial daily sums, one per group in each reading task, so it varies with
the machine's cores (5,593 on an earlier laptop) but stays about 400 times smaller.
[Concentration](../output/spark_skew_concentration.csv), [response](../output/spark_skew_response.csv).

**S3 physical plan.** Spark scans the by-run Parquet lake for five needed columns, aggregates
minute bars into daily rows, and shuffles those rows for lag windows and the company-pair join.
Small JDBC dimensions are broadcast hash joins. The pair self-joins are initially sort-merge
joins; adaptive execution converts them to broadcast joins when their sizes become known.
Pair correlations and final regime/sector means require aggregation shuffles. Explicit hints
reduce planned sort-merge joins from 14 to 2 and exchanges from 31 to 15. At execution they
save five shuffle stages and 836 shuffled rows; aggregation already makes S3 much smaller than
the minute-bar experiment. Median time is 0.907 versus 0.724 seconds, with overlapping ranges,
so the shuffle reduction is stronger evidence than a stable speed claim.
[Before](evidence/explain_before.txt), [after](evidence/explain_after.txt),
[measurements](../output/spark_plan_effect.csv).

## Independent validation

Two persisted results are checked using calculations outside Spark and independent source files.
Sampling uses seed 2026. [Results](../output/spark_validation.csv),
[sample](../output/spark_validation_sample.csv).

| Analysis | Independent calculation | Sample | Result |
|---|---|---|---|
| A1 daily OHLCV | M1's pandas daily bars and recomputed returns | 1,000 run-security-days | Counts exact; price difference 0; largest return difference 2.8e-17 |
| S4 completeness/rejects | DuckDB over the raw calendar, symbols, history, events and M1's Parquet outputs | Eight securities across three runs, plus two unresolved rows | Every count and ratio identical |

All **28 checks pass**. Count/ticker comparisons are exact; prices allow 0.005 and ratios 1e-9.
The window bonus compares A3's rolling 20-trading-day Window specification with a range self-join
on every **144,480 pair-days**. Both yield 119,742 correlations and the same 24,738 empty frames;
maximum difference **7.8e-16**, below 1e-9. The Window version shuffles 165,416 rows in 0.993 seconds,
versus 330,831 in 1.449 seconds for the self-join. [Window proof](../output/window_check.csv).

## Certification

Metric 10 now also reports company volume ratios of **1.3412, 0.9959 and 1.3607** for A, B and C:
trading is heavier at the open/close in A and C, and approximately flat in B. These compare mean
shares per accepted bar on normal-length days; [metrics](metrics.md) defines the population.
The existing certification rule still uses the INDEX return ratio.

| Run | Clustering | Fat tails | Leverage | Intraday shape | Crisis correlation | Passed |
|---|---|---|---|---|---|---:|
| RUN-2025A | Pass | Pass | Fail | Pass | Descriptive pass | 4/5 |
| RUN-2025B | Pass | Pass | Fail | Fail | Descriptive pass | 3/5 |
| RUN-2025C | Pass | Pass | Fail | Pass | Descriptive pass | 4/5 |

Leverage correlations are −0.104, −0.042 and +0.020, against a required value below −0.150;
the sample does not meet that rule in any run. The run configurations explain part of this. B is
simulated without a leverage term (`news_memory.gamma = 0`) and fails as it should. A and C are
simulated with one (`gamma = 0.6`), but with 122 daily index returns a correlation has a standard
error of about 0.09, so A's modest −0.104 cannot be told apart from chance at the 5% level, and C's
sample shows none (+0.020). A failed leverage verdict therefore means "not demonstrated in this
six-month sample", not "absent from the simulator". B's open/close ratio is 0.996 against 1.023,
consistent with its configuration's absent intraday boosts. C's clustering (0.162 against 0.150)
and fat tails (0.843 against 0.730) pass narrowly. Paired crisis-correlation increases are
+0.097776, +0.307239 and +0.058302. Their positive direction is a descriptive pass, without a
statistical confidence claim. Both scorecard tables contain the revised zero threshold.
The [dictionary](data_dictionary.md#certification-policy) states the chosen thresholds;
[metrics](metrics.md) gives the underlying values and policies.
