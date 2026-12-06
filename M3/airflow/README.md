# Airflow

The first checkpoint is implemented: the M3 Docker stack and the manually triggered
`marketsim_readiness` DAG. The full market pipeline is the next checkpoint.

## Run the first checkpoint

With Docker Desktop running, from `M3/`:

```sh
docker compose up -d
docker compose ps -a
```

Use Docker Compose 2.24 or newer (the configuration uses `!reset` to remove inherited
host ports). The first run builds the M2 Spark image if it is not already available.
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
remain in its official image, separate from the dashboard/MCP virtual environment.
No Docker socket is mounted into Airflow.

There is no triggerer service at this checkpoint because these tasks are synchronous.
Airflow's health endpoint consequently reports the triggerer as down; this is expected.
Add a triggerer if later DAGs use deferrable operators.

M3 has separate warehouse, metadata and log volumes. The Spark service still mounts
M2's generated files read-only. This checkpoint does not execute the M2 workflow,
load market facts, or change submitted M1/M2 code.

Configuration references: [Airflow in Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html),
[Simple auth manager](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/auth-manager/simple/index.html),
and [Docker Compose extends](https://docs.docker.com/compose/how-tos/multiple-compose-files/extends/).

## Implementation order

1. **Done:** add the M3 Docker Compose setup with Airflow, its metadata database, and the
   PostgreSQL, Kafka and Spark services needed by the pipeline. Keep Airflow's
   task-history database separate from the market warehouse.
2. **Done:** start Airflow and run the readiness DAG to check service connections and
   task execution before running the full dataset.
3. Add individual pipeline stages by reusing M1/M2 functions. The current M2
   batch runner passes an in-memory state dictionary between stages; separate
   Airflow tasks need adapters that read the saved intermediate files and tables.
   Pass data through those files and tables, not XCom.
4. Connect the full sequence: ingest, validate, clean/integrate, warehouse load,
   stream/analytics, metrics, dashboard preparation, and checks. Put topic creation,
   replay through end-of-stream, consumption, and Spark analyses inside the
   required `stream_analytics` TaskGroup. Run regime classification before analyses
   that depend on its labels.
5. Add retries and reuse M2's run-twice test in the checks task. Compare warehouse
   row counts and checksums across full runs, then demonstrate a warehouse-load
   failure followed by a successful automatic retry with the same final results.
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
