# M2: Contracts, warehouse, storage, Kafka, Spark

MarketSim Milestone 2: validated contracts at every door, a PostgreSQL warehouse, a live trading
session through Kafka, and the Spark analyses that certify each run against the stylized facts.
Due Friday 27 November 2026, 23:59. Built task by task (T0 to T26); this README grows with each task.

**Status, 25 November:** T0–T26 done. A fresh clone runs end to end with `docker compose up --build`, the full
test suite passes and every notebook runs top to bottom; all ten deliverables are ticked in the
[final checklist](#final-checks-and-deliverables-t26), with the [clean-clone report](docs/clean_clone.md). Start with the
[deliverables and review guide](docs/deliverables.md) for the requirements, notebooks, evidence, data totals and the
three audit findings still open. The verification log below is historical; later entries supersede earlier pending
checks and settings.

## How M2 builds on M1

M2 reuses Milestone 1 without changing anything inside `M1/`, which is already graded:

- **The raw data** is read from [`../M1/data/raw/`](../M1/data/raw/), read-only, and never copied
  (decision M2-T0-1).
- **The cleaning rules** come from M1's own module, [`../M1/marketsim/`](../M1/marketsim/), imported
  where it lives (decision M2-T0-2). Importing `marketsim_m2` makes `import marketsim` work, so the
  batch pipeline and the stream follow exactly the same rules.
- **M1's five policies** (nulls, time convention, symbol resolution, deduplication, reconciliation)
  still hold; [`docs/data_dictionary.md`](docs/data_dictionary.md) links to them.

## Complete workflow (T24)

From M2, with Docker Desktop running:

```sh
docker compose up --build
```

The `workflow` service waits for PostgreSQL, Kafka and Spark to be healthy, then calls the existing
commands sequentially: batch/warehouse, broken-input evidence, storage benchmark, stream replay
and both consumers, the live late-start/watermark proofs, Spark skew, regimes, ten analyses,
plan evidence, independent validation, the saved regime score, all twelve metrics and the
window-function bonus check. It stops on the first failing command. Each stage runs in its own
Python process so its client memory is released before the next stage.

Logs show each stage and finish with `COMPLETE` or `STOPPED`. The current stage, completed stages,
exit codes and timings are saved to `output/workflow_status.json`. The supporting services remain
running for notebooks and inspection after the workflow exits. To get an overall exit code and
stop services after the job finishes, use `docker compose up --build --exit-code-from workflow`.

```sh
docker compose logs -f workflow
docker compose ps -a workflow
docker compose up workflow             # repeat the complete workflow
```

For services and notebooks without automatically running the workflow:

```sh
docker compose up -d --build workbench adminer
```

Do not run a second workflow or manual consumer alongside the workflow. A rerun sends a new replay
and drains pending sessions for both consumer groups; database facts keep their stable source keys.
Separate replays can add repeated logical records to Kafka outputs, as documented in T13. No topics,
offsets, database volumes or raw files are reset. The existing regime score is reused only if its
recorded fingerprints match; a partial or stale score stops the run rather than rescoring the labels.

Allow about 8 GB for Docker; T24 defaults to the proven 1 GB Spark heap to leave room for batch work.
With a 6 GB Docker allocation, a fresh full run passed but a repeat with Spark's heap still resident
ran out of memory. On such a machine, run `docker compose restart spark` before repeating the workflow.
This restarts the compute service without clearing PostgreSQL or Kafka. More Docker memory avoids
needing this preparation; the runner cannot change Docker Desktop's memory allocation itself.
First startup downloads/builds the pinned images and dependencies. Benchmarks are rerun, so timings
and generated evidence may change. T26 is the separate clean-clone check.

## File layout

| Path | What it holds |
|---|---|
| `docker-compose.yml` | The stack: PostgreSQL, Adminer, Kafka, Spark, and the workbench where M2's Python runs. |
| `Dockerfile`, `requirements-workbench.txt`, `.dockerignore` | The workbench image: Python 3.11, the pinned packages and JupyterLab. |
| `spark/Dockerfile` | Spark 4.2.1 with the Kafka connector and the PostgreSQL JDBC driver built in. |
| `.env.example` | Every port and login, with their defaults; copy to `.env` only to change one. |
| `requirements.txt` | The pinned Python packages (Python 3.11). |
| `marketsim_m2/` | The M2 package. `config.py` holds every path and service address in one place; `setup_checks.py` checks the environment, the raw zone and the services. A map at the top of `__init__.py` lists which task wrote which file. |
| `notebooks/00_setup.ipynb` | The setup checks, shown: versions, imports, raw checksums, and one real job per service. |
| `marketsim_m2/contracts/` | T2: raw record models and the eleven rejection reasons, matching M1; T3 adds the one-reason rule for refused records. |
| `marketsim_m2/readers.py` | T3: the door. Every record of the seven batch files is checked by its model as it is read; failures are quarantined, or stop the run for a reference file. |
| `marketsim_m2/pipeline.py` | The batch pipeline, one stage per task (so far: `catalog`, `door`, `flatten`, `curate`, `dimensions`, `facts`, `aggregates`, `parquet`). |
| `marketsim_m2/storage.py` | T11: the curated bars as Parquet in five layouts and as CSV, written and read with DuckDB; the benchmark; the lake copy for Spark (`data/lake/canonical_bars/`, partitioned by run). |
| `marketsim_m2/catalog.py` | T6: the source-file catalogue: one row per pack file with its path, format, size, SHA-256, record count, per-type metadata and first ingestion time. |
| `marketsim_m2/warehouse/` | T7: `schema.sql`, the star schema in PostgreSQL (schemas `dw` and `analytics`); `__init__.py` creates it and reads back what PostgreSQL holds. T8: `load.py` builds the catalogue and dimension rows and upserts them (stage, then merge). T9: `load.py` also replaces the batch's slice of the five facts in one transaction and reads them back (zone 3); `measure.py` times five ways of loading the bars and measures what the text keys cost. T10: `aggregates.sql` rebuilds `symbol_daily_stats`, `run_daily_market` and `data_quality_metrics` from the facts, `aggregates.py` runs it and compares metrics 1 to 4 with M1's; `schema.sql` adds the views `expected_bars` and `vendor_comparison`. |
| `docs/warehouse_model.md` | T7: the warehouse model: every table's grain, key, expected rows and source, and the ER diagram. |
| `marketsim_m2/flatten/` | T5: `runs.sql`, `events.sql` and `symbol_history.sql` flatten the nested files in DuckDB; `__init__.py` runs them and compares the result with M1's pandas tables. |
| `notebooks/02_warehouse.ipynb` | Phase 2, shown: T5's flattening in DuckDB (how DuckDB sees the files, the time trap, objects to columns, lists to rows, the grain trap, the comparison with M1) and T6's catalogue (per-type metadata, same bytes same hash, pointing back), T7's star schema, T8's dimensions loaded twice, T9's facts loaded twice, read back, a failed load undone and the measurements, T10's aggregates and metrics beside M1's, and T11's layouts, benchmark and lake. |
| `output/source_catalog.csv` | T6: the source-file catalogue of the real pack, the record of each file's first ingestion. |
| `marketsim_m2/contracts/schemas.py` | T4: the Pandera schemas, one per zone hand-over, each row check named after the reject reason it guards. |
| `marketsim_m2/curate.py` | T4: M1's cleaning in M1's order on the door's admitted rows, with a zone contract at each hand-over, and the comparison with `M1/output`. |
| `marketsim_m2/broken_pack.py` | T4: builds deliberately broken copies of the pack in `data/` and, with `--evidence`, runs the pipeline on them. |
| `notebooks/01_contracts.ipynb` | The contracts, shown: the door's reason rule, the seven files, quarantine or halt, the stream's broken records, the handover to M1, the zone schemas, and the pipeline failing on broken input. |
| `output/door_report.csv`, `output/zone_checks.csv`, `output/curated_vs_m1.csv`, `output/flatten_vs_m1.csv` | Per batch file, what the door saw; per table, what its zone contract saw; per curated and per flattened table, whether it equals M1's. |
| `output/warehouse_checks.csv` | T9: per fact, the rows loaded and read back, whether they are identical, zone 3's verdict, the links checked and broken, and rows without a source. |
| `output/metrics_vs_m1.csv` | T10: metrics 1 to 4 from the warehouse beside M1's `output/metrics.csv`, per run and for all runs: numerator, denominator, value, equal. |
| `output/storage_benchmark.csv`, `docs/storage_benchmark.md`, `docs/evidence/storage_plans.txt` | T11: files, size and median query times of every layout on two disks; the report and the chosen partition key; DuckDB's `EXPLAIN ANALYZE` of the one-run query on each Parquet layout. |
| `docs/evidence/failing_run.txt` | What the pipeline printed on the two broken copies of the pack (exit code 1 each). |
| `docs/evidence/load_methods.csv`, `docs/evidence/key_costs.csv` | T9's measurements: five ways of loading the bars, timed; what the text keys cost against whole numbers. |
| `tests/` | Unit tests: `test_setup.py` (T0), `test_services.py` (T1), `test_contracts.py` (T2), `test_readers.py` (T3), `test_schemas.py` (T4), `test_flatten.py` (T5), `test_catalog.py` (T6), `test_warehouse_schema.py` (T7), `test_dimensions.py` (T8), `test_idempotent_load.py` (T9, the run-twice test; it needs the pipeline's saved curated tables and takes about 4 minutes) `test_aggregates.py` (T10; it needs the facts in the warehouse), `test_storage.py` (T11), `test_spark_skew.py` (T16; it needs Spark and the pipeline's lake and warehouse) `test_regime_no_labels.py` (T17) `test_analyses_df.py` (T18) and `test_analyses_sql.py` (T19), which need the analytics tables, `test_spark_plan.py` (T20), `test_validate.py` (T21), `test_metrics.py` (T22) and `test_window_check.py` (T23). |
| `marketsim_m2/spark/` | T16: `session.py` reaches Spark Connect and reads the lake and the dimensions (over JDBC); `skew.py` measures where activity concentrates (rows and volume per run and security, rows per Spark partition) and times the response, an explicit broadcast of every dimension. |
| `marketsim_m2/spark/analyses_df.py`, `marketsim_m2/spark/run.py` | T18: the five DataFrame-API analyses of Appendix C (A1 to A5), and the command that writes each to its PostgreSQL table in `analytics`, with its primary key and grain. |
| `marketsim_m2/spark/analyses_sql.py` | T19: the five Spark SQL analyses (S1 to S5) on temporary views, ending with the certification scorecard, which `run.py` also copies into `dw.run_certification`. |
| `marketsim_m2/spark/plan.py`, `docs/spark_plan.md`, `docs/evidence/explain_before.txt`, `explain_after.txt`, `output/spark_plan_effect.csv` | T20: S3's physical plan with and without the broadcast response, explained in a paragraph; both plans (before running, and what ran) and the measured effect. |
| `marketsim_m2/validate.py`, `docs/spark_validation.md`, `output/spark_validation.csv`, `output/spark_validation_sample.csv` | T21: A1 and S4 validated against an independent calculation (M1's pandas daily bars; DuckDB over the pack and M1's files) on a fixed-seed sample, with stated tolerances. |
| `marketsim_m2/metrics.py`, `docs/metrics.md`, `output/required_metrics.csv`, `output/required_metrics_vs_m1.csv`, `output/regime_score.csv`, `output/regime_confusion.csv`, `output/regime_score_record.json` | T22: the twelve required metrics in Spark with their policies (also `analytics.required_metrics`); metrics 1 to 4 beside M1's; metric 12, our regimes scored once against the held-out labels. |
| `marketsim_m2/spark/window_check.py`, `output/window_check.csv` | T23 (bonus): A3's rolling correlation with a Window spec against a version without one (`analyses_df.rolling_correlation_without_window`), compared on every pair and day; reported in `docs/spark_validation.md`. |
| `docs/certification.md` | T19: the scorecard explained: the rule, each run's verdict on each stylized fact, and why. |
| `marketsim_m2/regime.py` | T17: our own regime classification. Spark computes each run-day's spread between the index's and its companies' volatility; a hidden Markov model per run, with the run's own transition matrix, decodes calm, normal or stressed. It never reads the held-out labels. |
| `notebooks/04_spark.ipynb` | Phase 4, shown: T16's reads, the concentration of rows and volume, the partitions, and the join three ways with Spark's plans; T17's evidence, predicted levels, decoding and label-free checks; T18's five analyses read back from PostgreSQL; T19's SQL analyses and the scorecard; T20's plans; T21's validation; T22's metrics; T23's window check. |
| `output/regime_ours.csv`, `output/regime_checks.csv`, `docs/regime.md` | T17: every run-day's label with its evidence and probabilities (also in `dw.regime_ours` and `dw.run_daily_market.regime_ours`), the checks that need no labels, and the rule explained. |
| `output/spark_skew_concentration.csv`, `output/spark_skew_partitions.csv`, `output/spark_skew_response.csv`, `docs/spark_skew.md`, `docs/evidence/spark_skew_plans.txt` | T16: the measurements, the report and our response, and Spark's initial and final plans of the join in each variant. |
| `docs/data_dictionary.md` | Every M2 decision with its reason, tagged Given or Ours. |
| `docs/data_quality_findings.md` | What the contracts and the stream find that M1 did not cover. |
| `data/` | Large tables the pipeline rebuilds, seen by Spark as `/opt/m2/data`. Not committed. |

## Start interactive services only

You need Docker Desktop, running, with about 8 GB of memory for Docker. From this `M2` folder:

```sh
docker compose up -d --build workbench adminer
docker compose ps
```

The first start downloads and builds about 5 GB of images (Spark is the largest) and takes a few
minutes; later starts take seconds. `postgres`, `kafka` and `spark` should say `healthy`, and
`adminer` and `workbench` `Up`. This command does not launch the workflow. `docker compose down`
removes containers and keeps the named PostgreSQL volume; Kafka has no named data volume, so
removing its container loses its messages and offsets. `docker compose stop`/`start` retain the
existing containers. `docker compose down -v` deletes the PostgreSQL volume too.

| What | From the laptop | Login |
|---|---|---|
| JupyterLab (the workbench) | <http://localhost:8888/lab?token=marketsim> | token `marketsim` |
| Adminer | <http://localhost:8082> | System **PostgreSQL**, server **postgres**, username, password and database **marketsim** |
| Spark UI | <http://localhost:4041> | none |
| PostgreSQL from Python | `127.0.0.1:5435` | `marketsim` / `marketsim` |
| Kafka from Python | `127.0.0.1:9094` | none |
| Spark Connect from Python | `sc://127.0.0.1:15003` | none |

Inside the stack, the services reach each other by name: `postgres:5432`, `kafka:19092`,
`spark:15002`. From Python on the laptop, use `127.0.0.1`, not `localhost`: on Windows,
`localhost` tries IPv6 first and can stall for a minute. Every port differs from M1's and the
labs', so any of those stacks can run beside this one. All ports listen on `127.0.0.1` only.

## Where M2's Python runs

**In the workbench** (decision M2-T1-8). It is a container with Python 3.11, exactly the packages
of `requirements.txt` and JupyterLab, with the whole repository connected live at `/work`, so an
edit on the laptop is seen at once. It already knows the service addresses inside the stack.

- Notebooks: open <http://localhost:8888/lab?token=marketsim> and go to `M2/notebooks/`. To use
  Antigravity or VS Code instead, pick **Select Kernel → Existing Jupyter Server** and paste the
  same address.
- Scripts and tests:

  ```sh
  docker compose exec workbench python -m unittest discover -s tests
  ```

A laptop environment works too, wherever Windows' Smart App Control lets `psycopg` and
`confluent-kafka` load (see the decision for why that is not guaranteed). From this `M2` folder:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m unittest discover -s tests
```

On macOS or Linux: `python3.11 -m venv .venv`, then `.venv/bin/python -m pip install -r requirements.txt`.
M1 keeps its own `M1/.venv`: the two environments pin different pyarrow versions.

## Run the pipeline

```sh
docker compose exec workbench python -m marketsim_m2.pipeline
```

It runs every stage built so far and ends with exit code 0, or 1 with the reason when a contract
stops it: `catalog` (T6) describes and fingerprints every source file and checks it against
`SHA256SUMS`, `door` (T3) checks every record of the seven batch files, `flatten` (T5) flattens the
runs, the events and the symbol history in DuckDB into `data/flattened/pack/` and compares them with
M1's pandas tables, `curate` (T4) runs M1's cleaning on the admitted rows with a Pandera contract
at each zone hand-over, writes the curated tables to `data/curated/pack/` and compares them with
`M1/output`, `dimensions` (T8) creates the star schema in PostgreSQL and upserts the catalogue
and the dimensions, `facts` (T9) replaces the five facts in one transaction, reads them back and
checks them again, `aggregates` (T10) rebuilds the summary tables and metrics 1 to 4 in SQL and
compares the metrics with M1's, and `parquet` (T11) writes the bars as Parquet partitioned by run into
`data/lake/canonical_bars/` for Spark (these four only from the real raw zone). About 5 minutes, peaking
near 4.9 GB; the `facts` stage alone takes about 3 (one minute to load, two to read back and check), the
`aggregates` and `parquet` stages about 10 seconds each.

To repeat T11's storage benchmark (about 10 minutes: every layout written and timed on two disks):

```sh
docker compose exec workbench python -m marketsim_m2.storage --benchmark
```
`--stage door` runs the stages up to that one; `--raw-dir <folder>` reads another raw zone
without touching the committed outputs.

To repeat T9's measurements (about 6 minutes; every one is rolled back, so the warehouse is unchanged):

```sh
docker compose exec workbench python -m marketsim_m2.warehouse.measure
```

To see the pipeline fail on deliberately broken input (T4):

```sh
docker compose exec workbench python -m marketsim_m2.broken_pack --evidence
```

It builds two broken copies of the pack in `data/`, runs the pipeline on each (exit code 1 both
times) and saves what it printed in `docs/evidence/failing_run.txt`.

## Replay the stream (T12)

From M2 with Kafka and the workbench running:

```sh
docker compose exec workbench python -m marketsim_m2.stream.topics
docker compose exec workbench python -m marketsim_m2.stream.producer
docker compose exec -e T12_KAFKA_TEST=1 workbench python -m unittest discover -s tests -p test_producer.py -v
```

The producer also checks/creates the topics, so the first command is optional. The topics are
`marketsim.bars`, `marketsim.bars.curated`, and `marketsim.bars.rejected`, each with three partitions
and one replica. It refuses incompatible existing layouts without deleting or modifying them.

The producer sends the 1,813 data entries in source order, preserving broken message strings and
using tickers as keys. After delivery is confirmed, it sends the supplied end marker to each
partition: **1,816 Kafka messages from 1,814 source entries**. The original source position travels
in the `source_row` header. A consumer must finish all three partitions, not stop at the first EOS.
Replay is accelerated without sleeps; timestamps remain unchanged. Re-running appends another
session, and retry protection does not deduplicate separate executions. The T13 consumer performs
the cleaning and deduplication and fills the curated/rejected topics when it runs.

[Notebook 03](notebooks/03_stream.ipynb) demonstrates the producer. The optional live test uses
and deletes a separate temporary topic, never the real stream. Without `T12_KAFKA_TEST=1`, only
the ten producer unit tests run and the live test is explicitly skipped.

## Check the setup (T0–T1)

Run notebook 00 top to bottom, or the tests above. Both check that Python is 3.11, that every
package is exactly as pinned, that `marketsim` imports from `M1/`, that the nine raw files match
`M1/data/raw/SHA256SUMS`, and that PostgreSQL, Kafka and Spark each do one real job. A service test
is skipped, with its reason, when its service is not running or its library cannot load.

## Verification log

What was run to check each task, and what it showed.

T0 verification on 17 November 2026: `git pull` fast-forwarded to `bbd6cf1` (M1 wording only).
A fresh `M2/.venv` on Python 3.11.9 installed all eleven pinned packages, and `pip check` found no
conflict. Notebook 00 ran top to bottom on that kernel with no error: eleven of eleven packages as
pinned, `marketsim` imported from `M1/marketsim` (55 functions in its cleaning module), and nine of
nine raw files unchanged. The six tests in `tests/test_setup.py` pass.

T1 verification on 17 November 2026: `docker compose up -d --build` built the Spark image (all five
extra jars present in `/opt/spark/jars`) and the workbench image; postgres, kafka and spark were
healthy about 10 seconds after starting. Kafka runs with `-Xmx512m` and
`auto.create.topics.enable=false`, and advertises `kafka:19092` and `127.0.0.1:9094`. From the
workbench: PostgreSQL 17.11 answered; a 3-partition test topic carried one message out and back and
was deleted; producing to an unknown topic failed (`_MSG_TIMED_OUT`) and created nothing; Spark 4.2.1
counted `range(10)` to 10, wrote a 3-row table into PostgreSQL over JDBC that was read back and
dropped, and read a 5-row file through the `/opt/m2/data` mount. The same checks were first proven
with the tools inside the containers (`psql`, `kafka-topics.sh`, the console producer and consumer).
Notebook 00 ran top to bottom in the workbench with no error, and all nine tests pass, both in the
workbench and on the laptop. Memory at rest: Spark 767 MiB, Kafka 521 MiB, workbench 84 MiB,
PostgreSQL 73 MiB, Adminer 13 MiB, about 1.5 GB of Docker's 7.6 GB. During this task, Windows' Smart
App Control blocked the compiled parts of `psycopg` and `confluent-kafka` on the laptop (in `M1/.venv`
too) for a while; that led to decision M2-T1-8.

T2 verification on 17 November 2026: all 12 contract tests pass using local Python 3.11,
Pydantic 2.12.5, pandas 2.3.1 and pyarrow 19.0.1. Docker was stopped and the local packages
differ from the project pins, so verification in the pinned workbench is still pending.
No dependency pins were changed. The tests cover every row of the four reference/vendor CSVs,
all runs and events, all 1,814 stream entries, and a 2,048-row sample of batch Parquet.
The stream contains 1,787 structurally valid bars, 13 broken JSON strings, 13 bars whose close
is `"N/A"`, and one valid end marker. Structural validity does not imply acceptance by cleaning.
The tests also prove the eleven reasons match M1, reject deliberately wrong structures, and
confirm a duplicate with a missing close still gets M1's `DUPLICATE_BAR` reason. Real regime
labels were not read. M1 was not edited; no readers or pipeline integration were added (T3).
Rechecked on 20 November 2026 in the pinned workbench (Python 3.11.18, Pydantic 2.13.5, pandas
2.3.3, pyarrow 26.0.0): all 12 pass. The T2 bar model also passes every one of the 4,276,175 rows
of `bars_1m.parquet`, not only the sample (about 30 s).

To repeat T2's checks in the workbench:

```sh
docker compose exec workbench python -m unittest discover -s tests -p test_contracts.py -v
```

T3 verification on 20 November 2026: `python -m marketsim_m2.pipeline --stage door` in the
workbench checked all 4,287,235 records of the seven batch files in about 28 s (the bars take
27 s), quarantined none, wrote `output/door_report.csv` and exited with 0. The same rule run over
`stream_bars.json` gives 1,787 bars and the `EOS` record passing, 13 `UNPARSEABLE_RECORD` and 13
`SCHEMA_VIOLATION`. Small broken files show both outcomes: a vendor file's bad rows are quarantined
with one reason each (a row with an extra field and one with `"N/A"` as `SCHEMA_VIOLATION`, an empty
volume as `MISSING_REQUIRED_FIELD`), and a calendar with 30 February stops the run with exit code 1,
naming the row. A first version gave a CSV row with an extra field `MISSING_REQUIRED_FIELD`, because
Python's `csv` module stores extra values under an empty key; rows with the wrong number of fields
are now caught first, as `SCHEMA_VIOLATION`. M1's readers receive every row (10,831 vendor rows and
62 events checked in notebook 01). Notebook 01 runs top to bottom in the workbench with no error,
its kernel peaking near 0.56 GB, and all 41 tests pass (18 of them new, in `tests/test_readers.py`).

T4 verification on 20 November 2026: `python -m marketsim_m2.pipeline` in the workbench ran the door
and the new `curate` stage in about 1 minute 54 seconds, peaking at 4.8 GB, with exit code 0. The raw
bars matched §3.5 (4,276,175 rows, each once); M1's cleaning, run in M1's order on the admitted rows,
accepted 4,240,455 bars and rejected 35,720 with the same counts per reason as M1; every curated contract
passed (`output/zone_checks.csv`); and the canonical bars of each run, the rejects, the daily bars and
the reconciliation equal `M1/output` value for value (`output/curated_vs_m1.csv`), so M1's code gives
the same tables under pyarrow 26. `python -m marketsim_m2.broken_pack --evidence` showed the pipeline
failing twice with exit code 1 (`docs/evidence/failing_run.txt`): without its `close` column,
`bars_1m.parquet` is stopped at the door; with one problem per layer, the vendor row with an empty
volume is quarantined at the door, the three planted bars raise `INVALID_OHLC` to 1,273,
`INVALID_NUMERIC_RANGE` to 847 and `UNKNOWN_RUN` to 261, and the bar received on 5 July stops the run
at the curated freshness rule, which names it (source row 2,920,589). Two flaws were caught and fixed
while building: Pandera reports a check by its error text when it has one, so the reasons now live in
the check names and the readable rules in their descriptions; and a reject's detail quoted the first
column sharing a check name, so it is now looked up by the failing column too (a test caught it). The
door now also stops a Parquet file with the wrong columns or types (it would have quarantined every
row). Notebook 01 runs top to bottom with its two new sections, and all 57 tests pass (14 new, in
`tests/test_schemas.py`, and 2 new door tests).

T5 verification on 21 November 2026: `python -m marketsim_m2.pipeline --stage flatten` ran the door
and the new `flatten` stage, which turned `sim_runs.json` (4 objects) into 3 runs of 38 columns,
`events.json` into 62 events (60 earnings, JORV's 2-for-1 split as 2.0, GALR's 45-minute halt) and
`symbol_history.csv` into 3 changes, in about 0.3 s, and found each equal to M1's pandas table with
the same columns, types and values (`output/flatten_vs_m1.csv`). Measured first: DuckDB's automatic
detection reads `created_at` as a plain `TIMESTAMP` of 06:00 for `08:00:00+02:00`, the instant without
its offset, so the SQL states every type and converts times from their text; a test moves an event to
21:30 New York time and checks it keeps its local date (10 January) while its UTC instant is 11 January.
Broken copies of the files stop the SQL itself with a named reason: two RUN-2025B exports with
different seeds, climate states in another order, an earnings event with a split's details, an unknown
change type. Notebook 02 runs top to bottom in the workbench, and all tests pass (10 new, in
`tests/test_flatten.py`).

T6 verification on 21 November 2026: `python -m marketsim_m2.pipeline` ran the new first stage,
`catalog`, then the door, `flatten` and `curate`, with exit code 0 in about 2 minutes 10 seconds. The
catalogue holds the nine pack files (57,013,060 bytes hashed in about 1 s): every SHA-256 matches
`SHA256SUMS`; the record counts are 31, 3, 129, 4, 4,276,175, 10,831, 62, 1,814 and 369, the bars'
counted from the Parquet footer alone (5 zstd row groups); the door's seven counts equal the
catalogue's; and every curated row points at a catalogued file (`canonical_bars` 4,240,455 and
`rejects` 35,720 from `bars_1m.parquet`, `rejects` 3 from `events.json`), so the bars add up to the
catalogue's 4,276,175. Running the catalogue stage again left `output/source_catalog.csv` byte-identical,
first ingestion times included. A renamed copy keeps its hash; a file with one word changed gets a new
hash and ingestion time while the others keep theirs; a file that differs from `SHA256SUMS` stops the
run. Notebook 02 runs top to bottom with its T6 sections, and all 77 tests pass (10 new, in
`tests/test_catalog.py`). The evidence of T4 was regenerated, as the pipeline's output now starts with
the catalogue.

T7 verification on 21 November 2026: `warehouse/schema.sql`, run twice in the workbench against the
stack's PostgreSQL 17.11, created the schemas `dw` and `analytics`, the enum `dw.reject_reason` and 16
tables, and the second run changed nothing (the tables, keys and links read back from PostgreSQL's
catalogue were identical). PostgreSQL reports every table with its grain as a comment, the natural keys
(`security_id`, `run_id`, `date`, `minute_of_session`, `bar_id`, ...), 27 foreign-key links including every
`source_file` to the catalogue and none from a rejected record's `run_id`, and the 11 reject reasons in §4
order. Inside rolled-back transactions it refused a reason outside the enum, a reject pointing at an
uncatalogued file and a history row of an unknown security. The model is documented in
`docs/warehouse_model.md` with its ER diagram. Notebook 02 runs top to bottom with its T7 section, and all
84 tests pass (7 new, in `tests/test_warehouse_schema.py`). The tables are empty until T8 and T9.

T8 verification on 21 November 2026: the new `dimensions` stage loaded the catalogue (9 rows) and the
dimensions: `dim_run` 3, `dim_symbol` 31, `symbol_history` 3, `symbol_version` 34, `dim_date` 129 and
`dim_time` 390, in about 0.1 s, all inserted. A second load inserted 0 and updated 0, left every table's
checksum identical, and every table read back from PostgreSQL equals what was loaded, value for value.
VALX's current sector is Technology (`symbols.csv` says Energy; the history wins, M1's HIS-2), SEC009 points
at row 8 of `symbols.csv`, the 17 April early close is trading day 74 with 210 minutes, and 1 July is
trading day 124, outside the batch window. The view `dw.trading_minute` holds 48,180 minutes (124 trading
days × 390, less 180 on the early close); on 17 April its close band is 12:30-12:59 and midday 12:00-12:29.
Every run, security, date, minute and source file the curated facts use is in the dimensions. In
rolled-back transactions, a renamed company was updated in place (1 updated, 30 unchanged) and a row no
longer in the source was kept and reported. A first try failed loudly: a missing source row for the index
had made pandas store the column as decimals ("0.0"), which PostgreSQL refused for a whole-number column;
the column is now a nullable integer. The whole pipeline ran with exit code 0 in about 2 minutes; notebook 02
runs with its T8 section; all 93 tests pass (9 new, in `tests/test_dimensions.py`).

T9 verification on 21 November 2026: the new `facts` stage replaced the batch's slice of the five facts
in one transaction in about 77 s (the bars 63 s): `fact_bar_1m` 4,240,455, `fact_bar_daily` 10,926
(7,276 matched, 3,555 mismatched, 95 missing at the vendor), `fact_vendor_daily` 10,831, `fact_event` 59
(the 3 events of unlisted companies left out) and `fact_rejected_record` 35,723. Loading again rewrote every
row and left all 16 tables' row counts and checksums unchanged (`tests/test_idempotent_load.py`, and the
stage's own `same_as_before` column). Read back from PostgreSQL, every fact equals what was loaded, value for
value and type for type; T4's Pandera schemas passed again on the bars, the daily bars and the rejects
(zone 3); 16 links hold with 0 rows pointing nowhere and no row lacks its source (`output/warehouse_checks.csv`).
A load with a bar naming an unknown security, or a repeated `bar_id`, was refused after the bars had already
been emptied, and every table was as before; a stream row survived a batch load, and a bar that left the
source left the warehouse. Two measurements (`docs/evidence/`): writing the bars again takes 63 s our way,
93 s with T8's staged upsert, 98 s with `DELETE` instead of `TRUNCATE`, 277 s with one upsert per row and
293 s with the keys and links checked row by row; the text keys cost about 490 MB of the bars' 1.5 GB. The
first version used `DELETE`: three reloads left 8.5 million dead rows and a 2.7 GB table for 0.9 GB of bars,
and every load got slower, hence `TRUNCATE`. The whole pipeline ran with exit code 0 in about 5 minutes,
peaking at 4.9 GB; notebook 02 runs with its T9 section; all 101 tests pass (8 new). Spark stopped once while
the loads kept Docker busy (exit code 56, its executor lost the driver) and was restarted; its test then passed.

T10 verification on 21 November 2026: the new `aggregates` stage rebuilt the summary tables from the facts
in one transaction in about 11 s: `symbol_daily_stats` 10,926 rows (93 first-day returns empty, 31 securities
× 3 runs), `run_daily_market` 369 (3 runs × 123 days) and `data_quality_metrics` 34. Rebuilding again gave
the same checksums. Metrics 1 to 4 from the warehouse equal M1's `output/metrics.csv` exactly in all 26 rows
(`output/metrics_vs_m1.csv`): bar completeness 0.998975 (4,240,455 / 4,244,805), OHLC validity 0.999700,
reconciliation 0.671775 (0.638907 as delivered), rejected 0.008353 and late 0.004999; the completeness of each
of the 10,926 company-days equals M1's too. The vendor comparison done again in SQL (`dw.vendor_comparison`)
reaches M1's verdict and mismatched fields on all 10,926 days and finds FENM's unit, 100, by itself. The
returns, the market days and two days' intraday volatility recomputed in pandas equal the SQL values; JORV's
split day (1 April) halves the raw close but its adjusted return is -0.45%; a regime label survives a rebuild.
The first comparison flagged six values 1e-16 apart although every count was equal: pandas' default CSV
parser had read M1's 17-digit values inexactly; read with `float_precision="round_trip"`, all are equal. The
whole pipeline ran with exit code 0 in 284 s, peaking at 4.6 GB; notebook 02 runs with its T10 section; all
111 tests pass (10 new, in `tests/test_aggregates.py`).

T11 verification on 21 November 2026: `python -m marketsim_m2.storage --benchmark` wrote the 4,240,455 curated
bars in six layouts, each holding exactly the curated rows (same count and fingerprint) and giving the same
answer to every query, and timed four queries on each, on the shared folder and on the container's own disk
(`output/storage_benchmark.csv`, `docs/storage_benchmark.md`). CSV: 902.6 MB, 6.6 s for every query on the
shared folder. Parquet in one file: 181.7 MB with snappy, 84.6 MB with zstd, 0.09 to 0.39 s. Partitioned by
run: 3 files, 84.7 MB, 0.10 to 0.17 s, the one-run query reading 1 of 3 files (DuckDB's `EXPLAIN ANALYZE`); by
run and month: 18 files, 0.30 to 0.56 s, 6 of 18 read; by run and day: 369 files, 4.9 to 7.1 s. On the
container's disk the same 369 files take 0.05 s: each file costs most on the folder shared with Windows. The
lake is partitioned by run. Two fixes on the way: the first CSV came back with the empty `quality_flags` of most
bars as missing (CSV writes both alike; the column is now quoted and read with `allow_quoted_nulls = false`), and
DuckDB's `PARTITION_BY` left its files unsorted and split 369 folders into 1,098 files, so each folder is written
with its own `COPY`. The new `parquet` stage wrote `data/lake/canonical_bars/` (3 files, 84.7 MB, the curated
rows exactly) and Spark read it back: 4,240,455 bars, the run from the folder names. The whole pipeline ran with
exit code 0 in 270 s, peaking at 4.8 GB; notebook 02 runs with its T11 section; all 121 tests pass (10 new, in
`tests/test_storage.py`).

T12 verification on 21 November 2026: nine unit tests and the live Kafka round-trip test pass
(10 total, none skipped in the verified run). Docker Desktop and the project's Kafka 4.4.0
container were started locally; a temporary Python 3.11 environment used pinned
confluent-kafka 2.16.1 and Pydantic 2.13.5. The test read back all 1,813 data messages unchanged,
checked source order within each partition, stable ticker routing and one final EOS per partition,
and deleted its temporary topic. Repeated topic setup returned the same three-partition layout.
The first test exposed an admin-client lifetime issue in test cleanup; retaining the client until
its deletion request finishes fixed it, and the leftover temporary topic was removed.

Notebook 03's code cells were executed sequentially with Python (not through a Jupyter kernel),
creating the three real topics and delivering one replay to `marketsim.bars`: 1,816 acknowledged
messages, distributed 782 / 481 / 553 over partitions 0 / 1 / 2, including one EOS each. The
curated and rejected topics are empty for T13. No source data or M1 code was changed. The full
workbench and earlier batch tests were not rerun; T12 has been verified against the actual Kafka
service using the project's pinned Kafka client and Pydantic versions.

## Consume the stream (T13)

After T8's catalogue/dimensions are loaded, consume one pending T12 replay:

```sh
docker compose exec workbench python -m marketsim_m2.stream.consumer
docker compose exec -e T13_KAFKA_TEST=1 workbench python -m unittest discover -s tests -p test_consumer.py -v
```

`stream/cleaning.py` applies the existing record and M1 cleaning rules. `stream/consumer.py`
collects a finite session, writes the two warehouse facts, and publishes the curated/rejected
Kafka outputs. `stream/schema.sql` adds the recovery journal outside the warehouse schema.
[Notebook 03](notebooks/03_stream.ipynb) includes T13; [streaming.md](docs/streaming.md) explains
completion, retries and limits. A consumer waits for all three EOS markers and commits progress
only after database results are saved and Kafka outputs are confirmed. Output readers must use
`isolation.level=read_committed`. An identical replay does not multiply warehouse rows.

T13 verification on 21 November 2026: all eight consumer tests pass, including the live recovery
test against PostgreSQL 17.11 and Kafka 4.4.0. The temporary Python 3.11 environment uses the pinned
Pydantic, pandas, numpy, pyarrow, SQLAlchemy, psycopg and Kafka-client versions. The fresh local
warehouse was prepared with the existing T8 catalogue/dimension helper; no batch facts were loaded.
The rollback test changes bar volumes and then fails while writing rejects: all original checksums
return and no Kafka offsets advance. A simulated stop after the database commit leaves offsets
unchanged; restart reuses the saved decisions and publishes 1,671 accepted and 142 rejected records.
A subsequent run with that group finds no new replay. Temporary test topics/groups are removed.

The T13 notebook code cells were executed sequentially using Python (not a Jupyter kernel).
The real T12 replay was consumed into `marketsim-t13`: 1,813 data records, 1,671 accepted,
142 rejected; next offsets 782 / 481 / 553 for partitions 0 / 1 / 2. The two stream fact counts
read back as 1,671 and 142. M1 and the batch pipeline were not modified. Full batch tests and
T14's late-start experiment were not rerun. The finite consumer buffers through EOS, capped at
10,000 entries, to preserve M1's earliest-receipt deduplication rule.

## Late-start experiment (T14)

```sh
docker compose exec -e T14_KAFKA_TEST=1 -e T14_EVIDENCE=docs/evidence/late_start.json workbench python -m unittest discover -s tests -p test_late_start.py -v
```

The test completes the producer before starting a fresh consumer group, then restarts that same
group. It reuses T12/T13 without changing their behavior. Details are in
[streaming.md](docs/streaming.md#t14-start-the-consumer-after-production-finishes), with saved
[evidence](docs/evidence/late_start.json) and a T14 section in [notebook 03](notebooks/03_stream.ipynb).

T14 verification on 21 November 2026: the live late-start test passed against the local Kafka 4.4.0
and PostgreSQL 17.11 services, using the same temporary pinned Python environment as T13. All 1,816
messages were retained before the consumer began. A fresh group read all 1,813 data records,
producing 1,671 accepted and 142 rejected outputs with every source row accounted for once. Saved
next offsets equalled the partition ends (782 / 481 / 553). Restarting found no new replay and
changed neither the warehouse checksums, output-topic ends nor saved input offsets. Temporary
topics, group and the test's journal entry were removed. No production code changed; full batch
checks and retention-expiry behavior were not tested.

## Optional watermark and windows (T15)

```sh
docker compose exec workbench python -m marketsim_m2.stream.consumer --watermark
docker compose exec -e T15_KAFKA_TEST=1 -e T15_EVIDENCE=docs/evidence/watermark.json workbench python -m unittest discover -s tests -p test_windows.py -v
```

T15 adds `stream/windows.py`, optional handling in the consumer, and separate bonus snapshots
under `stream`. It uses a 60-second cutoff per run/ticker, keeps one rejection reason, and forms
five-minute OHLC/volume/count summaries from the accepted curated branch. It publishes final
results at EOS and leaves default T13 facts/topics unchanged. Details and limitations are in
[streaming.md](docs/streaming.md#t15-optional-watermark-and-five-minute-windows); notebook 03 shows
both the delayed-record evidence and full-replay totals. Run live tests sequentially.

T15 verification on 21 November 2026: all six watermark/window tests passed, including the real
Kafka/PostgreSQL delayed-record and recovery test. The source ASTR records at rows 27, 129, 165,
50 were sent in event-minute order 30, 34, 35, 31. The final record received exactly
LATE_BEYOND_WATERMARK; three were accepted. Two window volumes, 15,464 and 5,130, matched an
independent sum. A stop after database commit recovered the exact saved optional results.
Unit checks cover cutoff equality, independent tickers, invalid clock advances, duplicate reason
priority, window boundaries and empty results. Evidence: `docs/evidence/watermark.json`.

The complete retained replay was processed with the separate marketsim-t15 group: 1,813 data
messages, 1,671 accepted, 142 rejected, zero watermark rejects, 360 windows. Database read-back
confirmed total window volume 17,426,735 equals accepted volume, and window bar counts sum to
1,671. The baseline still holds 1,671 accepted stream bars. Evidence:
`docs/evidence/watermark_full_replay.json`. Receipt-delay LATE flags do not imply records arrived
behind the event-time watermark. T13's eight tests and T14's live test were rerun; the first T14
attempt overlapped the full replay and was refused by the single-consumer lock, then passed when
run sequentially. Notebook evidence cells were executed directly with Python, not a Jupyter kernel.
Full batch/Spark checks and unbounded streaming were not tested.

## Spark: where activity concentrates (T16)

```sh
docker compose exec workbench python -m marketsim_m2.spark.skew
docker compose exec workbench python -m unittest tests.test_spark_skew -v
```

Both need the stack and the pipeline's output: the lake `data/lake/canonical_bars/` and the loaded warehouse.
`skew.py` (about a minute) reads the 4,240,455 bars from the lake and the dimensions over JDBC, measures rows
and volume per run and per security, the rejects per run and the rows per Spark partition, then runs one join
three ways (adaptive execution off, Spark's default, explicit broadcast). It writes the three
`output/spark_skew_*.csv` tables and `docs/evidence/spark_skew_plans.txt`; [`docs/spark_skew.md`](docs/spark_skew.md)
explains them, and notebook 04 shows them. Our response for every later analysis is decision M2-T16-4: broadcast
every dimension explicitly.

Start Spark from a script, a module (`python -m ...`), a test or a notebook, not from `python -c "..."`. pyspark
4.2.1 treats a `-c` one-liner as its own doctest run and stops with "Could not find valid SPARK_HOME".

T16 verification on 21 November 2026, on macOS (Apple silicon) with Docker Desktop at 3 GB of memory and 1 GB of
swap. The Docker volume had been reset, so the warehouse was empty and `data/` was missing. The pipeline was run
once on the laptop with `M2/.venv` (Python 3.11.16, every pinned package), because its 4.9 GB peak does not fit
in a 3 GB workbench. It ended with exit code 0 in 214 s, peaking at a 5.5 GB memory footprint, with all 26 metric
rows equal to M1's and the lake written (3 files, 84.7 MB). No committed file changed. In the workbench, Spark
read 4,240,455 bars and `dim_run` 3, `dim_symbol` 31, `symbol_history` 3, `symbol_version` 34, `dim_date` 129 and
`dim_time` 390 rows over JDBC, with the `time` columns as text (`09:30:00`).

Measured:
- **Rows:** each run 33.33 %, each full-window security 3.38 %.
- **Volume:** INDEX 50.11 %, DALN 9.36 %.
- **Reject rate:** RUN-2025A 1.25 %, RUN-2025C 0.43 %.
- **Partitions:** hashing on `security_id` gave 716,183 to 1,336,170 rows per partition; hashing on `run_id`
  left 1 of 4 partitions empty.

The join of daily volume per run, sector and day (median of 5 runs after a warm-up, the same 2,583 rows every
way):

| Variant | Join | Rows shuffled | Median |
|---|---|---:|---:|
| adaptive execution off | sort-merge | 4,247,497 | 3.71 s |
| Spark's default | broadcast, after the bars were already shuffled | 4,243,865 | 1.99 s |
| explicit broadcast | broadcast | 5,593 | 1.43 s |

Notebook 04 runs top to bottom in the workbench (`jupyter nbconvert --execute`) with no error. The nine tests in
`tests/test_spark_skew.py` pass in the workbench (31 s). The whole suite ran with `M2/.venv` on the laptop,
against the stack, because the run-twice test needs more memory than a 3 GB workbench: 155 tests pass in 272 s
(a 3.8 GB peak footprint), and 4 are skipped, the opt-in live Kafka tests of T12 to T15 (`T12_KAFKA_TEST=1` and so
on), which were not run.

## Our regime classification (T17)

```sh
docker compose exec workbench python -m marketsim_m2.regime
docker compose exec workbench python -m unittest tests.test_regime_no_labels -v
```

`regime.py` (about 30 s) labels every run-day calm, normal or stressed and stores the labels in
`dw.regime_ours` and `dw.run_daily_market.regime_ours`, plus `output/regime_ours.csv` and
`output/regime_checks.csv`. A rerun gives the same labels. [`docs/regime.md`](docs/regime.md) explains the rule;
notebook 04, sections 6 to 9, shows it. It needs the pipeline's lake and warehouse. The held-out labels are
never read: the tests check the code, every file Python opens while it classifies, and that Spark cannot see them.

**Spark's memory.** `docker-compose.yml` gives Spark `SPARK_DRIVER_MEMORY`, `2g` by default. With Docker Desktop
at 3 GB, put `SPARK_DRIVER_MEMORY=1g` in `M2/.env` (git ignores it) and run `docker compose up -d spark`;
otherwise the kernel stops the Spark container once its heap has grown (decision M2-T17-7).

T17 verification on 21 and 22 November 2026, on the same Mac:
- **Labels:** 369 run-days labelled, one each.

  | Run | Calm | Normal | Stressed | Climate changes (expected) |
  |---|---:|---:|---:|---:|
  | RUN-2025A | 43 | 54 | 26 | 8 (4.5) |
  | RUN-2025B | 35 | 63 | 25 | 3 (4.5) |
  | RUN-2025C | 18 | 25 | 80 | 3 (3.8) |

- **Fit:** EM converged in 13 iterations, with noise 0.052 and offsets +0.057, +0.030 and +0.036. The
  configuration predicts every climate's spread within 0.06.
- **Certainty:** 365 days have a top probability of at least 0.9.
- **Companies' own volatility,** against normal (expected −0.35 and +0.51 from the variance multipliers):
  calm −0.59, −0.51, −0.35 and stressed +0.75, +0.44, +0.41, in RUN-2025A, B and C.
- **Spark's memory:** with Docker at 3 GB the Spark container was once stopped by the kernel (out of memory). The
  feature job was then cut to one window and one aggregation (31 s instead of 53, the same values), and Spark
  set to `1g`. After that, the labels were identical, the 18 T16 and T17 tests passed in the workbench (35 s),
  and Spark held at 1.6 GiB.
- **Notebook:** notebook 04 runs top to bottom in the workbench with no error.

## Spark analyses, DataFrame API (T18)

```sh
docker compose exec workbench python -m marketsim_m2.spark.run
docker compose exec workbench python -m marketsim_m2.spark.run A3 A5
docker compose exec workbench python -m unittest tests.test_analyses_df -v
```

`run.py` (about 40 s) builds the five analyses of Appendix C's left column in Spark's DataFrame API and writes each
to PostgreSQL with mode `overwrite`. It then gives each table its primary key and a comment naming its grain:

| Code | Table in `analytics` | Rows |
|---|---|---:|
| A1 | `daily_ohlcv` | 10,926 |
| A2 | `volatility_by_regime` | 368 |
| A3 | `rolling_correlation` | 144,480 |
| A4 | `intraday_profile` | 1,170 |
| A5 | `volatility_memory` | 279 |

Name codes to run only some of them. It needs the lake, the warehouse and T17's labels (for A2). The data dictionary
lists every table's grain and columns, and notebook 04, sections 10 to 15, reads them back.

T18 verification on 22 November 2026 (Docker at 3 GB, Spark at `1g`):
- **Run:** `run.py` wrote the five tables in 38 s, and every primary key was added, so no grain has a duplicate.
- **Independent checks** in `tests/test_analyses_df.py`, without Spark; all six tests pass in 1.3 s:
  - A1 equals `dw.fact_bar_daily` (M1's pandas) on all 10,926 bars and T10's returns to 1e-12.
  - A2, A3 (every pair and day of RUN-2025B) and A5 equal pandas on T10's returns to 1e-12.
  - A4 equals DuckDB on the lake to 1e-9.
- **Results:**
  - The index's realised volatility rises from calm to normal to stressed in every run: 0.17, 0.26, 0.57
    (RUN-2025A); 0.06, 0.17, 0.23 (B); 0.29, 0.36, 0.59 (C).
  - Parkinson against realised is 0.986 for the companies over all days.
  - A3 has 434 pairs per run, because YARL and DOVV never trade together.
  - The index's volatility memory at lag 1 is 0.50, 0.36 and 0.16.
- **Notebook:** notebook 04 runs top to bottom in the workbench with no error.

## Spark analyses, SQL, and the certification scorecard (T19)

```sh
docker compose exec workbench python -m marketsim_m2.spark.run
docker compose exec workbench python -m marketsim_m2.spark.run S5
.venv/bin/python -m unittest tests.test_analyses_sql -v
```

`run.py` now writes all ten analyses, about 30 s (28 s measured): T18's A1 to A5, and T19's S1 to S5 in Spark SQL on temporary views.

| Code | Table in `analytics` | Rows | What it holds |
|---|---|---:|---|
| S1 | `most_volatile_stocks` | 15 | The five most volatile companies per run (at least 60 daily returns) |
| S2 | `index_drops` | 15 | The five largest index drops per run, and the next day |
| S3 | `sector_correlation` | 27 | Correlation within and across sectors, by regime; the multi-table join |
| S4 | `completeness_and_rejects` | 95 | Completeness and rejects, by run, symbol and reason |
| S5 | `certification_scorecard` | 15 | Each run against each stylized fact; also copied into `dw.run_certification` |

[`docs/certification.md`](docs/certification.md) explains the scorecard. The data dictionary lists every table's
grain and columns, and notebook 04, sections 16 to 21, shows them.

T19 verification on 22 November 2026 (Docker at 3 GB, Spark at `1g`):
- **Run:** `run.py S1 S2 S3 S4 S5` wrote the five tables in 26 s, with every primary key added, and copied 15
  rows into `dw.run_certification`.
- **Independent checks:** the eight tests in `tests/test_analyses_sql.py` recompute every table without Spark
  (pandas on the warehouse, DuckDB on the lake) and agree within 1e-10. They pass in 6 s.
- **Scorecard:** RUN-2025A passes 4 of 5, RUN-2025B 3 and RUN-2025C 4.
  - Every run passes clustering, fat tails and crisis correlation.
  - No run shows the leverage effect beyond noise.
  - RUN-2025B's day is flat (its open and close boosts are 0).
- **Completeness:** 0.998975 over all runs, M1's metric 1 exactly.
- **Notebook:** notebook 04 runs top to bottom in the workbench with no error.

## Spark's plan, explained (T20)

```sh
docker compose exec workbench python -m marketsim_m2.spark.plan
docker compose exec workbench python -m unittest tests.test_spark_plan -v
```

`plan.py` (about two minutes) plans S3 twice from the same code:
- **before:** every broadcast hint removed;
- **after:** our response.

It saves `explain(mode="formatted")` and the plan adaptive execution really ran to
`docs/evidence/explain_before.txt` and `explain_after.txt`. It then runs both, checks they give the same 27 rows,
times them, and writes `output/spark_plan_effect.csv`. [`docs/spark_plan.md`](docs/spark_plan.md) is the
paragraph the brief asks for, with each step explained; notebook 04, sections 22 and 23, shows it.

T20 verification on 22 November 2026 (Docker at 3 GB, Spark at `1g`):

| | Before (no hints) | After (our response) |
|---|---:|---:|
| Sort-merge joins planned | 14 | 2 |
| Broadcast joins planned | 0 | 12 |
| Shuffles planned | 31 | 15 |
| Sorts planned | 24 | 8 |
| Rows shuffled at run time | 72,223 | 71,387 |
| Median time | 2.07 s | 2.32 s |

- **At run time,** adaptive execution turned every join into a broadcast in both plans. The 836-row difference is
  the three dimensions (30, 34 and 369 rows) being shuffled before that switch.
- **Time:** over four measurements, the faster variant alternated, so the response has no measurable time effect
  on S3.
- **One lake read:** the lake is planned to be read four times but is read once (`ReusedExchange`).
- **Tests:** the six tests in `tests/test_spark_plan.py` pass (2 s).
- **Notebook:** notebook 04 runs top to bottom with no error.
- **A caught mistake:** the first notebook run showed a different "before" plan, because A1 was still cached from
  T18. The plans now start from a cleared cache (decision M2-T20-5).

## Two analyses validated independently (T21)

```sh
.venv/bin/python -m marketsim_m2.validate
docker compose exec workbench python -m marketsim_m2.validate
```

`validate.py` takes a few seconds and needs no Spark. It compares two of Spark's persisted analyses with calculations
that touch neither Spark nor the warehouse's tables:
- **A1** against M1's pandas daily bars, on 1,000 run-security-days;
- **S4** against one DuckDB query over the course pack and M1's Parquet files, on 8 securities in every run plus the
  rows that name no company.

The sample is drawn with seed 2026. Counts must be exact, prices within half a cent, and ratios within 1e-9. It writes
`output/spark_validation.csv` and `output/spark_validation_sample.csv`, and exits with code 1 if a check fails.
[`docs/spark_validation.md`](docs/spark_validation.md) reports it; notebook 04, section 24, shows it.

T21 verification on 22 November 2026:
- **Checks:** all 28 pass (11 for A1, 17 for S4). Every count is exact, every price difference is 0, and the largest
  ratio difference is 2.8e-17.
- **Totals:** the independent side gives 4,244,805 expected, 4,240,455 accepted and 35,720 rejected bars overall,
  completeness 0.998975.
- **Tests:** the five tests in `tests/test_validate.py` pass, including that the sample is the same on every run and
  that the tolerances catch a 0.006 price difference.
- **A caught mistake:** the first run failed for ISTK. `symbols.csv` lists SEC009 twice, and the independent query now
  keeps one row per security, as M1 does (decision M2-T21-5).
- **Notebook:** notebook 04 runs top to bottom in the workbench with no error.

## The twelve required metrics (T22)

```sh
docker compose exec workbench python -m marketsim_m2.metrics
docker compose exec workbench python -m unittest tests.test_metrics -v
```

`metrics.py` (about 30 s) computes metrics 1 to 11 in Spark. It writes them to `analytics.required_metrics` and
`output/required_metrics.csv`, and compares metrics 1 to 4 with M1's in `output/required_metrics_vs_m1.csv`.
[`docs/metrics.md`](docs/metrics.md) gives every metric's value with its population, window, null policy and
estimator; notebook 04, sections 25 and 26, shows them.

Metric 12 was scored **once**, on 22 November 2026, after git confirmed the T17 rule and labels were as committed:

```sh
docker compose exec workbench python -m marketsim_m2.metrics --score-regimes
```

That command now refuses to run. Never delete `output/regime_score.csv` to run it again: the held-out labels are used
once (DD §3.8).

T22 verification on 22 November 2026:
- **Metrics 1 to 4:** all 26 of M1's rows are equal in numerator, denominator and value, after one fix. Spark rounds
  halves up, so it is told to round them to even, as M1 and the vendor do (decision M2-T22-4).
- **Metric 12:** 368 of 369 run-days right. Precision and recall are 1.0 everywhere except RUN-2025C, where normal's
  recall is 0.962 and stressed's precision is 0.988.
- **Tests:** the eight tests in `tests/test_metrics.py` pass. They check the moments against numpy and pandas, that
  the scorer refuses a second look, and that the rule still has the fingerprint that was scored.
- **Notebook:** notebook 04 runs top to bottom with no error.

## Bonus: the rolling correlation without a window (T23)

```sh
docker compose exec workbench python -m marketsim_m2.spark.window_check
```

`window_check.py` (about 25 s) computes A3's rolling 20-day pair correlation twice from the same daily returns:
- with its Window spec;
- without any window function: a self-join of each pair-day with the pair's previous 19 trading days, then a
  `groupBy`.

It compares the two on every pair and day and writes `output/window_check.csv`.
[`docs/spark_validation.md`](docs/spark_validation.md) reports it; notebook 04, section 27, shows both plans and the
result.

T23 verification on 22 November 2026:
- **Agreement:** all 144,480 pair-days agree, including 119,742 correlations and 24,738 empty ones in the same places.
  Every frame has the same number of days, and the largest difference is 7.8e-16.
- **Cost:** the window version shuffled 165,416 rows; the self-join shuffled 330,830 and built 2,642,220 frame rows.
- **Refactor:** A3's pair-building moved into a shared helper. `analytics.rolling_correlation` was rewritten with it,
  and T18's independent tests still pass.
- **Tests:** the two tests in `tests/test_window_check.py` pass.
- **Notebook:** notebook 04 runs top to bottom with no error.

## T24 verification

Verified on 23 November 2026 with Docker at about 6 GB and the 1 GB Spark heap. The first complete
run passed all fourteen stages in 502 seconds. A later complete run, after the integration fix
below, passed all fourteen stages in 588 seconds. Both reused the original regime score without
rescoring; all three score fingerprints matched after regime classification. The final warehouse
has 385 metric rows covering all twelve required metrics. All 28 independent Spark checks passed.

The repeat-run comparison covers fifteen warehouse tables: catalogue/dimensions, all five facts
and the three SQL summary tables. Every row count and fingerprint is identical to the first
successful run, including preservation of the stream's 1,671 accepted bars and 142 rejects.
Kafka offsets advance for each newly appended replay; recovery-journal entries and benchmark
measurements are expected to change. See [workflow_rerun.json](docs/evidence/workflow_rerun.json)
for both successful runs, the intervening failures, and the table comparisons;
[workflow_status.json](output/workflow_status.json) is the latest complete run.

Two integration issues were caught during repeat testing:

- A warm Spark server held about 1.5 GB after the first run. With Docker at 6 GB, the next batch
  cleaning process was killed by an out-of-memory event (exit -9); the runner stopped immediately.
  Restarting only Spark released its heap, preserving all database and Kafka state. The default
  Spark heap is now the proven 1 GB, and about 8 GB Docker memory is recommended for repeated runs.
- A newly created test topic was briefly absent from Kafka metadata after its creation was
  acknowledged. The shared topic helper now waits up to 30 seconds for visibility, while still
  refusing incompatible layouts. Its regression test and the live late-start test pass.

Four runner tests pass inside the workbench; all eleven producer tests, including the real Kafka
round trip and the new metadata-readiness test, pass. The workflow also runs the live T14 and T15
proofs sequentially. Compose configuration validation and patch whitespace checks pass. Generated
benchmarks/plans were refreshed; tiny differences in Spark correlation metrics are floating-point
addition-order differences, within the existing validation tolerances. M1 and T2–T11 production
code were not edited. The full unit-test suite and clean-clone proof remain for T26; this was a run
in the existing checkout with the existing PostgreSQL/Kafka state.

## Documentation handoff (T25)

The [deliverables guide](docs/deliverables.md) is the entry point for review: task/requirement links,
notebook order, evidence, distinct data populations, known limits and the three unresolved audit
findings. The [data dictionary](docs/data_dictionary.md) now includes a field guide and stream/
workflow outputs, alongside every task's decision log and the existing analysis/metric definitions.
The [warehouse model](docs/warehouse_model.md) includes T17's regime table and distinguishes T10's
summary rebuild from T19's scorecard load. Current run instructions distinguish the full workflow
from interactive services; historical verification entries remain dated and are not new test claims.

T25 verification on 23 November 2026: documentation and local links checked against the current
files and saved T24 results. No pipeline, database writes or live tests were run for this task.
T26 remains pending; the audit findings listed in the guide were documented, not fixed.

## Final verification attempt (T26)

[Clean-clone report](docs/clean_clone.md), [structured evidence](docs/evidence/t26_verification.json),
[initial failure](docs/evidence/t26_startup_failure.txt).

On 23–24 November 2026, commit `44f3f937a0151cb166502137e5a57b9182a9915d` was tested in a fresh local
clone matching remote HEAD, without generated M2 data or a local environment file, in a separate
Docker project with empty database state. The first one-command run stopped at the consumer's
initial offset request (`NOT_COORDINATOR`). Manual continuation with unchanged code passed the
remaining eleven stages and produced the expected data and twelve metrics. That continuation is
not counted as a successful first clean start.

All 25 test files were exercised in separate Python processes: 204 tests, 202 passed, one failure,
one error, zero skips. Both remaining test problems are T9's batch-only fixture/count assumptions
when stream facts already exist. Six Spark-dependent files were rerun successfully after correcting
a temporary harness entry-point problem; project tests/libraries were unchanged. All 153 local
documentation links checked at the start passed, and five notebooks parsed without executing their
kernels. See the report for exact failures, method and limitations. T26 sign-off remains blocked;
the earlier three audit findings also remain open. No production logic or tests were changed.

## Final checks and deliverables (T26)

[Clean-clone report](docs/clean_clone.md) · [structured evidence](docs/evidence/t26_signoff.json)

On 25 November 2026 a fresh clone, on a Docker with no M2 images, containers or volumes, ran
`docker compose up --build` to `COMPLETE: all 14 workflow stages passed` in 23 min 12 s. All fifteen warehouse tables
match T24's counts and fingerprints. Every test file ran in a fresh process with the live Kafka tests on: 210 tests,
all pass, none skipped. All five notebooks ran top to bottom with no error (118 code cells).

The check found three problems a cached, Linux-style setup had hidden, all fixed here:

- **The first build on a new machine failed** (`image ... already exists`): `workbench` and `workflow` built the same
  image in parallel. Now only `workbench` builds it (M2-T26-6, [docker-compose.yml](docker-compose.yml)).
- **A Windows clone stopped at stage 12**: Git for Windows checked `regime.py` out with CRLF, so it no longer matched
  the regime score's recorded fingerprint. `.gitattributes` now checks M2 out with LF on every OS (M2-T26-7).
- **One rewritten T9 test errored** on a SQLAlchemy transaction it opened by accident; it now ends it first (M2-T26-8).

One run also lost its PostgreSQL connection under memory pressure on a 7.7 GiB Docker. It did not happen again, and
the 8 GB guidance stands (M2-T26-9).

The ten deliverables of the brief, each checked in this run:

- [x] **Contracts.** Pydantic record checks, Pandera zone checks, one-reason quarantine and a deliberately broken
  input failing: [contracts](marketsim_m2/contracts/), [failing run](docs/evidence/failing_run.txt),
  [zone checks](output/zone_checks.csv).
- [x] **Star schema.** `dim_symbol` with its history table, facts carrying `security_id` and `ticker_as_traded`, and
  the run-twice test passing: [warehouse model](docs/warehouse_model.md), [schema](marketsim_m2/warehouse/schema.sql),
  [run-twice test](tests/test_idempotent_load.py).
- [x] **Spark plan.** `explain()` with scans, join strategy and shuffles, before and after the skew response:
  [plan explanation](docs/spark_plan.md), [before](docs/evidence/explain_before.txt),
  [after](docs/evidence/explain_after.txt).
- [x] **Parquet and DuckDB.** Partitioned Parquet benchmarked against CSV, with DuckDB queries over the files:
  [storage report](docs/storage_benchmark.md), [benchmark](output/storage_benchmark.csv).
- [x] **Catalogue.** Every source file catalogued, and the nested runs and events flattened in DuckDB:
  [catalogue](marketsim_m2/catalog.py), [source catalogue](output/source_catalog.csv),
  [flattening SQL](marketsim_m2/flatten/).
- [x] **Streaming.** Producer and consumer, with validation, deduplication, one-reason rejects, offsets committed after
  the write, and the late-start test: [streaming guide](docs/streaming.md), [stream code](marketsim_m2/stream/),
  [late start](docs/evidence/late_start.json).
- [x] **Bonus.** The 60 s watermark with five-minute windows, and a window-function analysis checked without a window:
  [watermark](docs/streaming.md#t15-optional-watermark-and-five-minute-windows),
  [delayed record](docs/evidence/watermark.json), [window check](output/window_check.csv).
- [x] **Ten Spark analyses.** All ten persisted as tables, with a join and a skew response, two validated
  independently: [runner](marketsim_m2/spark/run.py), [skew](docs/spark_skew.md),
  [validation](docs/spark_validation.md), [scorecard](docs/certification.md).
- [x] **Twelve metrics.** All twelve computed, 385 rows: [definitions](docs/metrics.md),
  [results](output/required_metrics.csv).
- [x] **Data dictionary.** Every decision of T0 to T26 with its reason: [data dictionary](docs/data_dictionary.md).

Also checked: one command from a clean clone (above), and every member has commits in `M2/`
(`git shortlog -sn -- M2/`: Daniel 11, Mohamed Albahaey 9, sultann-301 8). Still open: the three
[audit findings](docs/deliverables.md#open-audit-findings--recorded-not-fixed-by-t25) recorded by T25.
Left to the team: submit as the course asks, before Friday 27 November, 23:59.
