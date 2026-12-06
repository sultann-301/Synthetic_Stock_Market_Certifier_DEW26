# Airflow

The first checkpoint is implemented: the M3 Docker stack and the manually triggered
`marketsim_readiness` DAG. The pipeline's Python environment and shared storage are
also verified. The `marketsim_pipeline` DAG now connects
`ingest -> validate -> clean_integrate -> warehouse_load`.

## Run the first checkpoint

With Docker Desktop running, from `M3/`:

```sh
docker compose up -d --build
docker compose ps -a
```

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

The manually triggered `marketsim_pipeline` DAG currently has four tasks:

```text
ingest -> validate -> clean_integrate -> warehouse_load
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
docker compose exec airflow-scheduler /opt/marketsim/bin/python -m unittest discover -s /work/M3/airflow/tests -v
```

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
functions; the new adapter does not implement financial or cleaning rules.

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
`checks` DAG task will reuse this test when the remaining stages are connected.

## Implementation order

1. **Done:** add the M3 Docker Compose setup with Airflow, its metadata database, and the
   PostgreSQL, Kafka and Spark services needed by the pipeline. Keep Airflow's
   task-history database separate from the market warehouse.
2. **Done:** start Airflow and run the readiness DAG to check service connections and
   task execution before running the full dataset.
3. **Ingest, validate, clean/integrate and warehouse loading implemented:** individual stages reuse M1/M2 functions and
   exchange saved files rather than the M2 runner's in-memory state dictionary.
   Streaming and analytics are next. Pass data through files
   and tables, not XCom.
4. Connect the full sequence: ingest, validate, clean/integrate, warehouse load,
   stream/analytics, metrics, dashboard preparation, and checks. Put topic creation,
   replay through end-of-stream, consumption, and Spark analyses inside the
   required `stream_analytics` TaskGroup. Run regime classification before analyses
   that depend on its labels.
5. **Warehouse retry verified:** the existing M2 run-twice test passed, and a deliberate
   warehouse-load failure rolled back before a successful automatic retry with the
   same final results. Reuse the test in the final checks task and compare complete
   pipeline runs once the remaining stages are connected.
6. Save the successful DAG graph and retry evidence. Dashboard preparation must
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
