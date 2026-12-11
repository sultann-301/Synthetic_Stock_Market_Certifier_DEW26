# Airflow

The first checkpoint is implemented: the M3 Docker stack and the manually triggered
`marketsim_readiness` DAG. The pipeline's Python environment and shared storage are
also verified. The `marketsim_pipeline` DAG now connects
`ingest -> validate -> clean_integrate -> warehouse_load -> stream_analytics -> metrics -> dashboard_prep -> checks`.

## Run the first checkpoint

With Docker Desktop running, from `M3/`:

```sh
docker compose up -d --build
docker compose ps -a
```

On the local 16 GB Mac, Docker's allocation was increased from 8 GB to 10 GB for
the expanded stack. At 8 GB, repeated full runs could exhaust memory in the existing
pandas cleaning stage after Spark warmed up, especially with another project's
container running. Set this in Docker Desktop's Resources settings; changing the
allocation restarts Docker. M3 continues to inherit M2's original Spark settings.

In a fresh clone, create the git-ignored `M2/data/` folder first (`mkdir M2/data` from the repository
root). The `pipeline_data` volume is mounted at `/work/M2/data`, inside the read-only `M2/` mount, and
Docker cannot create that mount point itself: without the folder, `airflow-init` fails with
`create mountpoint for /work/M2/data mount: ... read-only file system`.

Use Docker Compose 2.24 or newer (the configuration uses `!reset` to remove inherited
host ports). The first run builds the M3 Airflow image and the M2 Spark image.
Later builds reuse cached layers when their inputs have not changed.
Allow time for Airflow's database initialization and service health checks.
`airflow-init` should finish with exit code 0; the other seven services should be healthy.

Open <http://localhost:8083>. This local coursework setup uses Airflow's Simple auth
manager with automatic admin access; the UI is bound to the host's loopback interface.
Find `marketsim_readiness`, unpause it, and click **Trigger**. Its graph is:

```text
postgres_query -> kafka_port -> spark_port
```

The first task runs a read-only PostgreSQL query. The other tasks test TCP connections
to Kafka and Spark; they do not send Kafka records or execute Spark analyses. Each
task has two retries, a ten-second retry delay and a thirty-second execution limit.
The DAG has no automatic schedule, allows one active run, and pushes no XCom results.

The same run can be triggered from a terminal:

```sh
docker compose exec airflow-scheduler airflow dags unpause marketsim_readiness
docker compose exec airflow-scheduler airflow dags trigger marketsim_readiness
```

For troubleshooting and stopping the stack:

```sh
docker compose logs --tail 50 airflow-scheduler airflow-dag-processor airflow-api
docker compose down
```

Stopping retains the database and log volumes. Adding `-v` deletes M3's saved databases
and logs, so use it only when intentionally resetting this stack.

## What the services do

| Service | Job |
|---|---|
| `airflow-db` | Stores task history and DAG metadata in a separate PostgreSQL database. |
| `airflow-init` | Creates or migrates that metadata database, then exits. |
| `airflow-api` | Serves the browser UI and the task execution API. |
| `airflow-dag-processor` | Reads the DAG files and registers them with Airflow. |
| `airflow-scheduler` | Schedules and executes tasks using LocalExecutor, with at most two task processes. |
| `postgres`, `kafka`, `spark` | Reuse the M2 service definitions for this separate M3 Compose project. |

The configuration lives in `M3/docker-compose.yml` because it will also coordinate
the dashboard and MCP server. DAG code lives in `airflow/dags/`. Airflow's packages
remain in its base image, separate from the pipeline environment described below
and the dashboard/MCP virtual environment.
No Docker socket is mounted into Airflow.

There is no triggerer service at this checkpoint because these tasks are synchronous.
Airflow's health endpoint consequently reports the triggerer as down; this is expected.
Add a triggerer if later DAGs use deferrable operators.

M3 has separate warehouse, metadata, log and pipeline-file volumes. The readiness
checkpoint only tests service connections; the pipeline DAG below loads market
facts using the unchanged M1/M2 code.

Configuration references: [Airflow in Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html),
[Simple auth manager](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/auth-manager/simple/index.html),
and [Docker Compose extends](https://docs.docker.com/compose/how-tos/multiple-compose-files/extends/).

## Pipeline environment and shared files

`Dockerfile` extends the official Airflow image with a separate Python 3.11 virtual
environment at `/opt/marketsim`. It installs the exact packages in
`M2/requirements.txt` without installing them into Airflow's interpreter. Only
`airflow-init` builds this shared image, avoiding competing builds of the same tag.
Its Dockerfile-specific ignore file limits the build context to M2's requirements.

Pipeline tasks will use `/opt/marketsim/bin/python`. Code edits remain live through
read-only source mounts; changing dependencies requires rebuilding the image.

| Host source / Docker volume | Path inside Airflow | Access |
|---|---|---|
| `M1/` | `/work/M1` | Read-only code, raw inputs and reference outputs |
| `M2/` | `/work/M2` | Read-only code and reference files |
| `M2/output/` | `/work/M2_reference_output` | Read-only original evaluation evidence |
| `M3/airflow/` | `/work/M3/airflow` | Read-only M3 orchestration code |
| `marketsim_m3_pipeline_data` | `/work/M2/data` | Writable generated intermediate files |
| `marketsim_m3_pipeline_output` | `/work/M2/output` | Writable generated reports and results |

The two writable volumes cover M2's fixed output paths inside the containers, so
the existing code writes to M3 storage while host files under M2 remain unchanged.
Spark reads the same `pipeline_data` volume at `/opt/m2/data`, read-only. It waits
for Airflow initialization so the volume is first populated from directories owned
by the Airflow user. Docker manages these volumes across host operating systems.
`docker compose down` retains them; `docker compose down -v` deletes them along with
the M3 databases and logs.

Run the environment check after the services are healthy, from `M3/`:

```sh
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/check_environment.py
```

The check imports the M1/M2 pipeline, verifies every pinned package and all nine
input paths, writes three temporary Parquet values, and asks Spark to read those
exact values. It also checks output writes and removes its temporary files.
It does not execute any market-processing stage.

To inspect generated files on the host, copy a selected directory out, for example:

```sh
docker compose cp airflow-scheduler:/work/M2/output ./output-review
```

Setup references: [extending the Airflow image](https://airflow.apache.org/docs/docker-stack/build.html)
and [Docker volumes](https://docs.docker.com/engine/storage/volumes/).

## Ingest and validate

The manually triggered `marketsim_pipeline` DAG runs through the final checks:

```text
ingest -> validate -> clean_integrate -> warehouse_load -> stream_analytics -> metrics -> dashboard_prep -> checks
```

`ingest` reuses M2's catalogue functions to check all nine required input files
against `SHA256SUMS` and save their fingerprints, sizes, formats and record counts.
Unchanged content retains its first ingestion timestamp on reruns. Missing inputs,
missing fingerprints and mismatched fingerprints fail the task.

`validate` reloads the saved catalogue from disk and checks the seven batch inputs
with M2's existing record validators. It checks counts against the catalogue and
verifies that the input bytes still match their ingested fingerprints before and
after scanning. The stream file and held-out evaluation labels are catalogued here
and consumed in their later streaming and evaluation stages.

Broken reference files or whole-file structures halt validation. Bad individual
records in the supported record files are quarantined, retaining their source
position, original payload and rejection reason. These are structural checks;
duplicates, price rules, trading sessions and other business rules belong to cleaning.

All tasks call `run_stage.py` using `/opt/marketsim/bin/python`. Each command runs
only its named stage. The DAG is manual, allows one active run, retries failures
twice with a ten-second delay, and pushes no XCom results. The tasks have a
twenty-minute execution limit.

Results are stored in the M3-owned `pipeline_output` volume at `/work/M2/output`:

| File | Meaning |
|---|---|
| `source_catalog.csv` | Inventory of all nine input files and their fingerprints. |
| `validation_report.csv` | Per-file counts of checked, passed and quarantined records. |
| `quarantine.parquet` | Structurally rejected records and their original source information. |
| `validation_complete.json` | Successful validation totals and fingerprints of the three files above. |

M3 uses the name `validation_report.csv`; the submitted M2 report retains its original
name. The adapters reuse M2's internal validator functions without changing M2 code.

The validation completion marker is removed at the start of ingest or validate. Outputs are staged
only after all validation checks pass, then each file is atomically replaced and
the marker is published last. Old report files may remain after a failed attempt:
downstream stages must require the completion marker and verify its fingerprints
before consuming any output. Run commands sequentially; do not use the CLI against
the default outputs while the DAG is active.

From `M3/`, trigger the DAG with:

```sh
docker compose exec airflow-scheduler airflow dags unpause marketsim_pipeline
docker compose exec airflow-scheduler airflow dags trigger marketsim_pipeline
```

Or open <http://localhost:8083>, select `marketsim_pipeline`, unpause and trigger it.
New DAG discovery can take a few minutes. After adding a new DAG file, refresh it
immediately with `docker compose restart airflow-dag-processor` if needed.

For an individual stage and its tests:

```sh
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py ingest
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py validate
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py clean_integrate
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py warehouse_load
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py dashboard_prep
docker compose exec airflow-scheduler /opt/marketsim/bin/python /work/M3/airflow/run_stage.py checks
docker compose exec airflow-scheduler /opt/marketsim/bin/python -m unittest discover -s /work/M3/airflow/tests -v
```

Run pipeline tests in this container environment. The dashboard/MCP `.venv` does
not contain every pipeline-only package, such as Pandera.

For ingest/validate fixtures, the runner accepts `--raw-dir` and `--output-dir`. The tests
use small temporary copies of the supplied inputs and cover reruns, failure exit
codes, bad records, broken schemas, changed inputs, count mismatches and interrupted
publication. Failed checks never leave a valid completion marker.

Operator reference: [Airflow BashOperator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/bash.html).

## Clean and integrate

`clean_integrate` verifies the validation completion marker and its file fingerprints,
then restores M2's per-file validation results, including quarantined source positions.
It calls the existing `pipeline.stage_flatten` and `pipeline.stage_curate` functions.
All cleaning rules, schema checks and comparisons against M1 come from those existing
functions; the adapter does not implement financial or cleaning rules.

The functions write flattened tables to `/work/M2/data/flattened/pack/` and cleaned
tables to `/work/M2/data/curated/pack/` in M3's `pipeline_data` volume. These include
accepted minute bars, rejects, daily bars, vendor reconciliation and reference tables.
The existing `flatten_vs_m1.csv`, `curated_vs_m1.csv` and `zone_checks.csv` reports go
to M3's output volume. `--output-dir` selects the validation handoff to read; these
reused M2 stages retain their configured data and report output paths.

Airflow marks the task successful only after both existing stages finish, including
their M1 comparisons. Warehouse loading depends on that success. The focused
handoff tests cover restored quarantine records and refusal of missing or modified
validation results; existing M1/M2 checks cover the cleaning itself.

## Warehouse load and retry demonstration

`warehouse_load` reloads the cleaned Parquet tables and uses M2's existing dimension
and fact loaders, dimension read-back checks and fact read-back checks. One database
transaction covers both the reference information and the five fact tables. A
failure inside that transaction rolls back its writes. M2's fact loader also keeps
existing stream rows when replacing the batch slice.

Read-back releases the full minute-bar input after writing it, then reloads one
simulation run at a time for M2's existing checks. The smaller fact tables are
checked alongside each run. This bounds peak memory on the 8 GB Docker allocation;
it does not change the values, schemas or cleaning rules.

Normal runs have `fail_warehouse_once=false`. To demonstrate recovery, enable this
boolean in Airflow's trigger form, or from a terminal in `M3/`:

```sh
docker compose exec airflow-scheduler airflow dags trigger marketsim_pipeline --conf '{"fail_warehouse_once":true}'
```

On the first warehouse attempt, the task writes and checks all rows, then deliberately
raises an error before commit. After rollback, it records that every table's row count
and checksum equals the pre-attempt snapshot, using M2's existing `load.snapshot`.
Airflow waits ten seconds and retries. The second attempt commits normally. The
parameter applies only to that DAG run and remains false for ordinary runs.

Attempt number, run ID and the validated boolean are passed through environment
variables, not interpolated into a shell command. Attempt evidence is written to
`output/warehouse_runs/<run-id-hash>/attempt_<number>.json`; the full run ID is stored
inside each file. Successful read-back results are saved as `warehouse_checks.csv`
only after commit. Checksums are stored as strings to preserve their full precision.

The existing M2 run-twice test can be run directly, after the first successful load:

```sh
docker compose exec -w /work/M2/tests airflow-scheduler /opt/marketsim/bin/python -m unittest test_idempotent_load.TestRunTwice.test_loading_twice_changes_nothing -v
```

Run this separately from active pipeline runs. It performs real loads against M3's
warehouse and compares every warehouse table's row count and checksum. The final
`checks` DAG task runs this whole test file on every complete run (see below).

## Stream, analyse and compute metrics

`stream_analytics` is an expandable Airflow TaskGroup with six sequential tasks:

```text
create_topics -> replay -> consume -> prepare_analysis -> classify_regimes -> spark_analyses
```

Their full task IDs begin with `stream_analytics.`. Topic creation reuses M2's
create-if-missing logic and preserves existing Kafka data. Replay calls M2's
producer at its existing 100-message/second rate and waits for confirmed delivery
of the data and all three partition end markers. `stream_replay.json` records
the delivery counts and the partition end offsets after replay.

The consumer task uses M2's baseline consumer, then its existing optional watermark
consumer. Each drains complete replays through EOS. Baseline accepted and rejected
records go to the warehouse; the optional 60-second cutoff and five-minute summaries
remain in M2's separate `stream` schema. Consumers retain their existing groups,
transactional publication and recovery journal. The adapter checks that both groups
committed through this replay's end offsets. A retry can therefore recognize work
already committed by a previous attempt. `stream_consume.json` records the consumed
sessions, committed offsets and baseline accepted, rejected and late-accepted counts.
Run this DAG and its CLI stages sequentially; do not start another producer against
the same topics while it is active.

`prepare_analysis` reuses M2's aggregate stage and `storage.write_lake`. The summaries
use the batch slice, preserving M1 comparisons even after stream rows are loaded.
The Parquet lake contains the cleaned batch bars; Spark reads it through the shared
data volume. M2 checks its fingerprint against the cleaned table before swapping it
into place. `classify_regimes` calls the existing classifier, which labels 369 batch
run-days calm, normal or stressed. Those labels are stored before the ten existing
Spark analyses run. Analyses replace their named `analytics` tables using M2's
runner. Its unordered floating-point averages showed roughly 1e-16 drift between
replays. M3 persists the classification's numeric features/probabilities, sector
mean correlations and the scorecard's crisis-correlation value to twelve decimal
places. Intraday mean absolute returns use fourteen decimal places because their
values are much smaller. These adjustments affect stored precision only; M2's
calculations, labels, scored CSV and verdicts are unchanged. The existing independent
comparisons still apply. M3 reuses M2's certification copy statements after normalizing
the saved summaries, keeping the warehouse scorecard consistent with its source.

The following `metrics` task calls M2's existing twelve-metric calculation. Before
that, it verifies M2's original one-time evaluation fingerprints and requires the
regenerated `regime_ours.csv` to match the scored predictions exactly. It copies
the original score, confusion table and score record into M3's output volume, keeping
the original scoring timestamp. It never calls the scorer. Missing or changed
evidence stops the task. Repeating the copy also recovers an interrupted earlier copy.
Metrics are saved to `analytics.required_metrics` and `required_metrics.csv`, with
the existing M1 comparison in `required_metrics_vs_m1.csv`. Metric 11's correlation
values are persisted to twelve decimal places, matching the correlation-summary
policy above; the CSV is then exported from the saved table. Metrics 1–4 retain
their exact M1 values. The original one-time evaluation files are copied unchanged.

No dependencies or M1/M2 source changes were needed. The extra read-only mount at
`/work/M2_reference_output` makes the original score accessible while `/work/M2/output`
continues to hold M3's generated files. Apply the Compose change with
`docker compose up -d` before triggering the expanded DAG.

An end-to-end run checks that tasks work together: file paths, schemas, consumer
progress and ordering can fail even when each task passed separately. It uses the
same calculations and checks already present. Dashboard preparation and the final
checks task are described below.

TaskGroup reference: [Airflow Task SDK](https://airflow.apache.org/docs/task-sdk/stable/api.html#airflow.sdk.TaskGroup).

## Dashboard preparation

`dashboard_prep` follows metrics. It reuses M2's `aggregates.build` to refresh the
existing `dw.symbol_daily_stats`, `dw.run_daily_market` and `dw.data_quality_metrics`
tables. The rebuild preserves the classifier's labels in `run_daily_market` and
leaves the Spark analyses and required metrics in place for Streamlit to read.
No extra chart-specific tables are needed at this step.

The refresh and its freshness marker commit in one database transaction. After the
summaries are rebuilt, the task upserts one row in `dashboard.refresh_status`:

| Column | Meaning |
|---|---|
| `singleton` | Always true; the primary key keeps exactly one latest-refresh row. |
| `dag_run_id` | Airflow run that prepared these results; passed as a bound SQL parameter. |
| `data_as_of` | Database timestamp at completion of the refresh, including its time zone. |

The dashboard will read this timestamp for its **data as of** label. It describes
data-refresh completion, rather than Airflow's eventual end time after the future
checks task. A failed refresh rolls back its summary changes and leaves the previous
marker intact. Before the first successful refresh there is no marker. On a successful
rerun, the business results stay the same and the one freshness row advances.
Freshness metadata lives outside `dw`, so M2's warehouse run-twice comparison remains
focused on business results.

The fixture-only tests stay under `tests/`. The live refresh/rollback test runs
separately against a populated M3 warehouse:

```sh
docker compose exec airflow-scheduler /opt/marketsim/bin/python -m unittest discover -s /work/M3/airflow/integration_tests -v
```

Run it while the DAG is idle; the next successful DAG run replaces its test marker.

## Final checks: run twice inside the DAG

`checks` is the DAG's last task. It proves that a complete second run leaves the warehouse unchanged:

1. It snapshots every table in `dw`, `analytics` and `stream`: row count and checksum, using the same
   expression as M2's `load.checksum` (`count(*)` and the sum of `hashtextextended(row::text, 0)`), read in
   one `REPEATABLE READ` transaction. Checksums are strings, as in `warehouse_retry.json`.
2. It runs M2's run-twice test file, `M2/tests/test_idempotent_load.py`, unchanged, in a child process, so
   its pandas frames are released when it ends. The task fails if any test fails or errors, and also if any
   is **skipped**: the test skips itself when PostgreSQL or the cleaned tables are missing, and a skip proves
   nothing.
3. It snapshots again. The test's own loads must leave every table exactly as the DAG left it.
4. It compares that snapshot with the previous successful run's and fails on any change, naming each table
   with its old and new row count and checksum.

Two tables are left out of the comparison because they are meant to move:

| Table | Why | What is checked instead |
|---|---|---|
| `dashboard.refresh_status` | Records each refresh's time (not in the compared schemas). | Nothing; `dashboard_prep` owns it. |
| `stream.completed_session` | M2's Kafka recovery journal. Each replay adds one session per consumer group, keyed by that replay's offsets and stamped with `now()`. | Append-only: every earlier session must still be present with the same input hash. |

The first complete run has nothing to compare with, so it passes and becomes the baseline. Only a passing
run replaces the baseline. A retry of a run that already passed compares with the run before it, never with
itself. The baseline lives in M3's output volume at `/work/M2/output/checks/latest_success.json`, beside
every run's report in `checks/runs/`. `docker compose down -v` therefore resets it together with the
warehouse, so the first run after a reset starts a new baseline.

Each run's report and M2 test log are also copied to [`evidence/checks/`](evidence/checks/) through a
writable bind mount (`./airflow/evidence/checks:/work/M3/evidence/checks`); the rest of `M3/airflow` stays
read-only in the containers. If that folder cannot be written, the task logs a warning and still passes or
fails on the comparison alone. A report contains the run ID and try number, the M2 test counts, the full
snapshot, the run it was compared with, and every difference found.

The task takes about seven minutes, almost all of it M2's eight tests (about 6½ minutes on an 8 GB
Docker allocation), which load the full warehouse twice. Its unit tests
use fake snapshots and need no database; the integration test checks, against the live warehouse, that the
`dw` part of the snapshot equals M2's `load.snapshot` exactly:

```sh
docker compose exec airflow-scheduler /opt/marketsim/bin/python -m unittest discover -s /work/M3/airflow/tests -v
docker compose exec airflow-scheduler /opt/marketsim/bin/python -m unittest discover -s /work/M3/airflow/integration_tests -v
```

### A second retry switch: the `FAIL_ONCE` Variable

Besides the run parameter `fail_warehouse_once`, the Airflow Variable `FAIL_ONCE` (`true`, `1` or `yes`)
also makes the first `warehouse_load` attempt fail after writing rows. Unlike the parameter it is global:
while it is set, every run's first warehouse attempt fails. The task reads it when `warehouse_load` starts,
several minutes after the trigger, so delete it only once that task has finished:

```sh
docker compose exec airflow-scheduler airflow variables set FAIL_ONCE true
docker compose exec airflow-scheduler airflow dags trigger marketsim_pipeline
# wait until warehouse_load has failed once and succeeded on its retry, then:
docker compose exec airflow-scheduler airflow variables delete FAIL_ONCE
```

Tasks receive Variables from the API server, which decrypts them with the Fernet key. All Airflow
containers therefore share `AIRFLOW__CORE__FERNET_KEY` from the `x-airflow` block in `docker-compose.yml`.
Before that key was added, each container generated its own. A Variable set from the scheduler's CLI then
could not be decrypted by the API server ("Can't decrypt _val for key=FAIL_ONCE" in its log), and tasks
silently got the default. To check the switch, read the `warehouse_load` task log: the first attempt says
"Deliberate warehouse failure after writes, before commit". Do not rely on `airflow tasks render`. The CLI
runs outside the task supervisor and never reads Variables from the metadata database, so it always
renders `'false'` for the Variable.

Checked on 11 December 2026 with a temporary probe DAG that used the same template, since deleted:

| Case | Rendered value in the task |
| --- | --- |
| Variable `true` | `true` |
| Variable `TRUE` | `true` |
| Param only | `true` |
| Neither | `false` |

## Final evidence

This is the submitted evidence for the finished DAG, produced on 11 December 2026 from a clean stack
(`docker compose down -v`, then `docker compose up -d`) on Windows with Docker's default 8 GB allocation.
It supersedes the earlier `warehouse_retry*`, `warehouse_baseline.json` and `warehouse_run_twice.txt`
evidence, which predates the stream and checks stages. Everything is in [`evidence/final/`](evidence/final/).

| Run | Result | Duration |
|---|---|---|
| `t2_clean_1` | All 13 tasks succeeded on their first try; `checks` recorded the baseline. | 16 m 34 s |
| `t2_clean_2` | All 13 tasks succeeded on their first try; `checks` found all 30 tables identical to `t2_clean_1`. | 16 m 10 s |
| `t2_retry` (`fail_warehouse_once=true`) | `warehouse_load` try 1 failed on purpose after writing every fact, rolled back, and was retried automatically; try 2 and every later task succeeded. | 19 m 17 s |

- **Graph view:** [the full run page](evidence/final/graph_view_t2_clean_2.png), with the run's state and
  task list, and [a close-up of the graph](evidence/final/graph_view_t2_clean_2_graph.png), both with the
  `stream_analytics` TaskGroup expanded and every task successful.
- **Run twice:** `t2_clean_2`'s [checks report](evidence/checks/) compares 30 tables (17 `dw`, 11
  `analytics`, 2 `stream`): none changed, none missing, none added; all 8 M2 run-twice tests passed,
  none skipped. The stream journal grew from 2 to 4 sessions with none lost or changed.
- **Fail and retry:** [try 1's log](evidence/final/retry_warehouse_load_try_1.log) ends with
  "Deliberate warehouse failure after writes, before commit" after writing 4,240,455 minute bars, 10,926
  daily bars, 10,831 vendor rows, 59 events and 35,723 rejects; its
  [snapshot](evidence/final/retry_warehouse_load_try_1.json) shows all 17 `dw` tables back at their
  pre-attempt row counts and checksums. [Try 2's log](evidence/final/retry_warehouse_load_try_2.log) exits
  with code 0, and its [snapshot](evidence/final/retry_warehouse_load_try_2.json) equals the clean run's
  for all 17 tables. The retry run's own `checks` then compared all 30 tables with `t2_clean_2`: identical.
- **Summary:** [`final_evidence.json`](evidence/final/final_evidence.json) holds every task try of the three
  runs (state, try number, times), the run-twice comparison, and the retry's row counts and checksums.

To regenerate it, from `M3/` after the three runs (Node 22+ and Chrome or Edge on the host):

```sh
node airflow/graph_screenshot.mjs t2_clean_2 airflow/evidence/final/graph_view_t2_clean_2.png
python airflow/collect_evidence.py t2_clean_1 t2_clean_2 t2_retry
```

`graph_screenshot.mjs` drives headless Chrome through its DevTools protocol (no packages): it opens the
run, switches to the Graph view, presses **Expand all task groups** and **Fit View**, and saves the page and
a close-up at twice the pixel density. `collect_evidence.py` reads task tries from Airflow's API on
`localhost:8083`, and the logs and attempt snapshots through `docker compose exec`.

## Implementation order

1. **Done:** add the M3 Docker Compose setup with Airflow, its metadata database, and the
   PostgreSQL, Kafka and Spark services needed by the pipeline. Keep Airflow's
   task-history database separate from the market warehouse.
2. **Done:** start Airflow and run the readiness DAG to check service connections and
   task execution before running the full dataset.
3. **Implemented through dashboard preparation:** individual stages reuse M1/M2 functions and
   exchange saved files rather than the M2 runner's in-memory state dictionary.
   Streaming, analyses and metrics are connected. Pass data through files
   and tables, not XCom.
4. **Done:** the final checks task follows dashboard preparation. The `stream_analytics`
   TaskGroup now contains topic creation, replay through end-of-stream, consumption,
   analysis preparation, regime classification and Spark analyses in dependency order.
5. **Warehouse retry verified:** the existing M2 run-twice test passed, and a deliberate
   warehouse-load failure rolled back before a successful automatic retry with the
   same final results. The final checks task reuses the test and compares complete
   pipeline runs.
6. **Done:** save the successful DAG graph and retry evidence (see Final evidence). Dashboard preparation must
   refresh its summaries and save the pipeline finish time for "data as of".

Start with one active pipeline run at a time to avoid competing warehouse writes
and Kafka replays. Reuse the existing calculations and retain M1/M2's submitted code.

## Verification

On 6 December 2026, Compose configuration and inherited service paths were checked,
all seven long-running services became healthy, and initialization exited 0. Airflow
reported no DAG import errors. The scheduler executed `setup_review_1` successfully:
all three tasks passed on their first attempt in about five seconds overall.
The host-facing API confirmed the successful run and healthy scheduler, metadata
database and DAG processor. Saved task states: [readiness evidence](evidence/readiness.json).
Browser rendering was not inspected because browser automation was unavailable.

The pipeline-environment checkpoint also passed on 6 December 2026: the custom
image built successfully and pip found no broken requirements. All 11 direct package
pins match M2, all nine raw input paths are visible, and the source mounts are
read-only. Spark 4.2.1 read exactly `[1, 2, 3]` from the temporary shared Parquet
file; output writes also passed. The unchanged readiness DAG then passed all three
tasks on their first attempts under the custom image, with no DAG import errors.
All seven long-running services were healthy and initialization exited 0.
Saved results: [pipeline environment evidence](evidence/pipeline_environment.json).

The ingest/validate checkpoint passed on 6 December 2026. Eleven focused tests pass,
including failure exit codes and interrupted publication. Airflow imported the new
DAG without errors, and its dependency, retry and no-XCom settings were checked.
Both `ingest_validate_review_1` and `ingest_validate_review_2` succeeded on their
first task attempts in about twenty seconds each. The catalogue has nine files;
validation checked 4,287,235 records across seven batch files, all structurally valid,
with zero quarantined. All four saved output files are byte-identical across runs.

Review the [validation report](evidence/validation_report.csv),
[source catalogue](evidence/source_catalog.csv), and
[run states and output fingerprints](evidence/ingest_validate.json).
This proves file-stage repeatability; warehouse evidence is recorded below.

The three-stage run `clean_integrate_review_1` passed on 6 December 2026 in about
76 seconds, with all tasks succeeding on their first attempts. Cleaning produced
4,240,455 accepted minute bars, 35,723 rejected records and 10,926 daily bars.
All three existing flattening comparisons and all six existing cleaned-output
comparisons against M1 passed. One focused handoff test was added and the existing
quarantine test extended; the full M3 stage suite has 12 passing tests.
Review the [cleaned-output comparison](evidence/curated_vs_m1.csv),
[flattening comparison](evidence/flatten_vs_m1.csv), and
[run and row-count evidence](evidence/clean_integrate.json).

Warehouse loading and its retry demonstration passed on 6 December 2026. The normal
run `warehouse_load_review` initially hit Docker's memory limit during read-back
(SIGKILL, exit -9); its automatic second attempt succeeded. Read-back was then changed
to release the full minute-bar input and check one simulation run at a time. The
13 focused M3 tests pass, including a regression test for that memory behavior.

The existing M2 `TestRunTwice.test_loading_twice_changes_nothing` test passed against
the real M3 warehouse, without skips. Its final snapshot matched the normal-load
baseline. In `warehouse_retry_review`, attempt 1 deliberately failed after all five
fact tables were written and checked, before commit. All 17 warehouse tables then
matched their pre-attempt row counts and checksums, confirming rollback. Airflow
automatically retried; attempt 2 and the overall DAG succeeded. Its final snapshot
exactly matched the baseline across all 17 tables. No further memory kills occurred,
and all seven long-running services remained healthy.

Review the [normal-load baseline](evidence/warehouse_baseline.json),
[run-twice test log](evidence/warehouse_run_twice.txt),
[retry states and snapshot comparisons](evidence/warehouse_retry.json),
[failed attempt log](evidence/warehouse_retry_attempt_1.txt),
[successful retry log](evidence/warehouse_retry_attempt_2.txt), and
[read-back report](evidence/warehouse_checks.csv).

The streaming/analytics/metrics checkpoint passed on 7 December 2026. The complete
`stream_metrics_review_5` run succeeded through all eleven tasks. Its first execution
of every task succeeded on attempt 1; after the metric-11 precision adjustment, the
metrics task was deliberately repeated and also succeeded. This second successful
attempt is an idempotence check, not recovery from a failed metrics task.

Replay delivered 1,813 updates and three partition end markers. Both consumer modes
committed through the replay's end offsets. The baseline warehouse holds 1,671 accepted
stream rows and 142 stream rejects, with no late-accepted rows in this supplied replay.
The optional watermark branch produced 360 five-minute windows. Classification saved
369 run-day labels, the ten Spark analyses populated their tables, and the metrics
table contains 388 rows covering all twelve required metrics. The original one-time
classification score and its timestamp were reused unchanged.

All 17 warehouse tables have identical row counts and checksums before and after the
complete DAG rerun. After the final metric-11 precision change, repeating the metrics
task left all 28 warehouse/analytics table snapshots unchanged, including the canonical
row fingerprint of all 388 metrics. Seventeen focused M3 tests and 24 existing M2
analysis/metrics tests passed, with no skips in the latter suite. M1/M2 source files
and their submitted outputs are unchanged.

At 8 GB, warm full reruns exposed memory kills in the existing cleaning stage. The
user increased Docker to 10 GB. The final complete run and a separate run of the
original cleaning stage with Spark fully warm both passed, including all M1 comparisons.
No memory kills occurred after the restart, and all seven services were healthy.
The temporary row-batching and smaller Spark heap/worker experiments were removed.

Review the [final task states, snapshots and repeatability evidence](evidence/stream_metrics.json),
[replay report](evidence/stream_replay.json), [consumer report](evidence/stream_consume.json),
[required metrics](evidence/required_metrics.csv),
[M1 metric comparison](evidence/required_metrics_vs_m1.csv),
[Spark task log](evidence/stream_analyses.txt), [repeated metrics task log](evidence/stream_metrics_task.txt),
[warm cleaning log](evidence/stream_warm_cleaning.txt),
[focused tests](evidence/stream_stage_tests.txt), and [existing M2 tests](evidence/stream_m2_tests.txt).

Dashboard preparation passed on 7 December 2026. The complete twelve-task run
`dashboard_prep_review_1` succeeded on every first attempt in about five minutes.
The latest-refresh table contains exactly one row for this Airflow run, with
`data_as_of = 2026-12-07T21:02:37.637499+00:00`, within the dashboard task's execution
interval. All 17 business tables retained their pre-run row counts and checksums.
The 17 existing focused tests passed. One live integration test also passed: two
successful refreshes preserved the summaries and advanced the single marker, then
an injected failure rolled back changed summaries and preserved the previous marker.
No M1/M2 files or dependencies were changed.

Review the [task states, freshness row and warehouse comparison](evidence/dashboard_prep.json),
[dashboard task log](evidence/dashboard_prep_task.txt),
[live refresh/rollback test](evidence/dashboard_prep_integration.txt), and
[existing focused tests](evidence/dashboard_prep_tests.txt).

The final checks task passed its run-twice proof on 11 December 2026, on a fresh M3 stack on Windows with
Docker's default 8 GB allocation. Run `t1_run_twice_1` succeeded on every first attempt (about 18 minutes);
its `checks` ran all eight M2 tests (none skipped), snapshotted 30 tables (17 in `dw`, 11 in `analytics`,
2 in `stream`) and recorded them as the baseline. Run `t1_run_twice_2` also succeeded on every first
attempt; its `checks` found all 30 tables identical to the first run's, row counts and checksums, while
the stream journal grew from 2 to 4 sessions with none lost or changed. Then one marked row was inserted
into `stream.window_5m` and the stage was run from the CLI as `t1_drift_demo`: it failed with
`stream.window_5m [360, ...] -> [361, ...]` and kept `t1_run_twice_2` as the baseline. The row was deleted
and the warehouse again matched that baseline. The 22 new unit tests and the 17 existing ones pass, as do
the three live snapshot tests, which confirm that the `dw` part of the snapshot equals M2's `load.snapshot`.

Review the [first run's snapshot](evidence/checks/t1_run_twice_1_d30ed4c0.json),
[the second run's comparison](evidence/checks/t1_run_twice_2_45fc74eb.json),
[the drift demonstration](evidence/checks/t1_drift_demo_ca325bf6.json), and each run's
M2 test log beside it.
