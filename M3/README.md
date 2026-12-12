# Milestone 3: orchestration, dashboard and agents

M3 adds no new data. One Airflow DAG runs the M1 and M2 pipeline end to end. A Streamlit dashboard shows the
certification results from the warehouse, and an MCP server lets an agent query that warehouse safely. Everything
runs in one Docker Compose stack, except the MCP server and the agent, which run from a local Python environment.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Course pack: M1/data/raw (read-only)"]
        RAW["bars_1m.parquet · events.json · sim_runs.json<br/>symbols.csv · symbol_history.csv · exchange_calendar.csv<br/>vendor_daily.csv · regime_labels.csv · SHA256SUMS"]
        SB["stream_bars.json"]
    end

    subgraph AF["Airflow 3.4 (docker compose): DAG marketsim_pipeline, each task runs airflow/run_stage.py, which calls the M1/M2 functions"]
        direction LR
        ING["ingest"] --> VAL["validate"] --> CI["clean_integrate"] --> WL["warehouse_load<br/>(retries 2 × 10 s,<br/>FAIL_ONCE retry test)"]
        WL --> SA
        subgraph SA["TaskGroup stream_analytics"]
            direction LR
            CT["create_topics"] --> RP["replay"] --> CO["consume"] --> PA["prepare_analysis"] --> CR["classify_regimes"] --> SP["spark_analyses"]
        end
        SA --> MET["metrics"] --> DP["dashboard_prep"] --> CHK["checks<br/>(M2 run-twice test +<br/>table checksums)"]
    end

    FILES[("Files between tasks<br/>volumes pipeline_data, pipeline_output:<br/>catalogue, validation report, quarantine,<br/>curated Parquet lake")]
    KAFKA[["Kafka<br/>marketsim.bars / .curated / .rejected"]]
    SPARK[["Spark Connect<br/>sc://spark:15002"]]
    PG[("PostgreSQL warehouse 'marketsim'<br/>127.0.0.1:5436<br/>schemas dw · analytics · stream · dashboard")]
    EV["airflow/evidence/checks/<br/>snapshots and comparisons"]

    RAW --> ING
    SB --> RP
    CI -. "writes" .-> FILES
    FILES -. "reads" .-> WL
    WL -- "dims + facts, one transaction" --> PG
    CT & RP --> KAFKA
    KAFKA --> CO
    CO -- "dw.fact_bar_1m, stream.*" --> PG
    PA -- "Parquet lake" --> FILES
    FILES -. "read-only mount" .-> SPARK
    SP --> SPARK
    SPARK -- "JDBC: analytics.*" --> PG
    CR -- "dw.regime_ours" --> PG
    MET -- "analytics.required_metrics" --> PG
    DP -- "dw summaries,<br/>dashboard.refresh_status (data as of)" --> PG
    CHK --> EV

    subgraph USE["Read the warehouse"]
        DASH["Streamlit dashboard<br/>service 'dashboard', :8501<br/>read-only sessions, st.cache_data"]
        MCP["MCP server mcp/server.py (stdio)<br/>list_tables · describe_table · run_query<br/>sqlglot guard · role marketsim_reader<br/>200-row cap · 5 s timeout"]
        LOG["mcp/logs/calls.jsonl"]
        AGENT["Analyst agent mcp/agent.py<br/>+ eval set mcp/evals/"]
        OLLAMA["Ollama qwen2.5:3b, :11434<br/>(compose profile 'agent')"]
    end

    PG -- "read-only" --> DASH
    PG -- "read-only role" --> MCP
    MCP --> LOG
    AGENT <-- "MCP tools" --> MCP
    AGENT <-- "chat API" --> OLLAMA
```

The source of this diagram is [`docs/architecture.mmd`](docs/architecture.mmd). How it maps to the code:

- **The DAG** is [`airflow/dags/pipeline.py`](airflow/dags/pipeline.py). Every task is a `BashOperator` that runs
  [`airflow/run_stage.py <stage>`](airflow/run_stage.py) in the pipeline's own Python environment. That script
  calls the existing M1 and M2 functions, which are mounted read-only. Tasks hand data to each other through
  files in two Docker volumes and through warehouse tables, never through XCom.
- **Services** (all in [`docker-compose.yml`](docker-compose.yml)):
  - `postgres`, `kafka` and `spark` reuse M2's definitions;
  - `airflow-db`, `airflow-init`, `airflow-api`, `airflow-scheduler` and `airflow-dag-processor` run Airflow;
  - `dashboard` runs the Streamlit app;
  - `ollama` and `pull-model` start only with `--profile agent`.
- **The MCP server and the agent** run on the host from `M3/.venv`, over stdio. They reach the warehouse on
  `127.0.0.1:5436` and Ollama on `127.0.0.1:11434`.

## Run it from a clean clone

You need Docker Desktop with Compose 2.24 or newer, with at least 8 GB of memory given to Docker (10 GB is
safer), and about 10 GB of free disk. For the MCP server and the agent, you also need Python 3.11. Commands are
for PowerShell; on macOS or Linux use `.venv/bin/...` instead of `.\.venv\Scripts\...`.

**1. Clone the repository and create one empty folder.** `M2/data/` is git-ignored, but Docker mounts a volume
there inside the read-only `M2/` mount. Docker cannot create that folder itself, so without it `airflow-init`
fails with `create mountpoint for /work/M2/data mount: ... read-only file system`.

```powershell
git clone https://github.com/sultann-301/ya_hanana_ya_sa3dena_m3lomtak_di_3ndena_fintech marketsim
cd marketsim
mkdir M2/data
cd M3
```

**2. Start the stack.** The first build of the Airflow, Spark and dashboard images takes several minutes.

```powershell
docker compose up -d --build
docker compose ps -a
```

`airflow-init` exits with code 0, and every other service should then show `healthy`.

**3. Trigger the DAG.** Open Airflow at <http://localhost:8083> (no login), select `marketsim_pipeline`, unpause it
and click **Trigger**. Or, from a terminal:

```powershell
docker compose exec airflow-scheduler airflow dags unpause marketsim_pipeline
docker compose exec airflow-scheduler airflow dags trigger marketsim_pipeline
```

A clean run takes about 15 to 20 minutes. In the Graph view, `stream_analytics` is one box; click it to expand
its six tasks. The run is finished when `checks` is green. To prove idempotence, trigger the DAG a second time:
its `checks` task fails if any table in `dw`, `analytics` or `stream` differs from the first run.

**4. Open the dashboard** at <http://127.0.0.1:8501>. Every page shows **Data as of** with the time the
`dashboard_prep` task finished. Open it once the DAG run has succeeded. Before that, the warehouse is empty and
the pages show errors or empty states. Their cached results last up to ten minutes: if you opened the dashboard
too early, choose **Clear cache** from the app menu (⋮) and rerun.

**5. Run the MCP server and the guard demo.** These need the local Python environment:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python mcp/guard_demo.py
```

The demo answers one good query, then refuses three bad ones: `DROP TABLE fact_bar_1m`, two statements in one
call, and a `DELETE` hidden in a CTE. Every call is logged to `mcp/logs/calls.jsonl`. To use the server from an
MCP client, register it over stdio, for example `claude mcp add marketsim -- .venv/Scripts/python mcp/server.py`.
See [mcp/README.md](mcp/README.md).

**6. Optional (Bonus 1): the analyst agent and its eval set.** This starts Ollama and downloads the model, about
5 GB the first time:

```powershell
docker compose --profile agent up -d
docker compose logs -f pull-model
.\.venv\Scripts\python mcp/agent.py "Which stylized facts failed in RUN-2025B?"
.\.venv\Scripts\python mcp/evals/run_evals.py
```

Wait for `success` in the `pull-model` log before running the agent. On an NVIDIA GPU, add
`-f docker-compose.yml -f docker-compose.gpu.yml` to the first command.

**Stop the stack** with `docker compose down`. This keeps the warehouse and Airflow history. `docker compose down
-v` also deletes every M3 volume, for a fresh start.

### Ports

| Port (loopback only) | Service |
| --- | --- |
| 8083 | Airflow UI and API |
| 8501 | Streamlit dashboard |
| 5436 | PostgreSQL warehouse (`marketsim` / `marketsim`; MCP reader `marketsim_reader`) |
| 11434 | Ollama (with `--profile agent` only) |

These differ from M1's warehouse on 5434 and M2's on 5435, so all three stacks can run side by side.

## Layout

```text
M3/
  airflow/            DAG, stage runner, checks task, Airflow image, orchestration evidence
  streamlit/          dashboard app, pages, headless check, screenshots, dashboard image
  mcp/                MCP server, SQL guard, reader role, guard demo, agent, eval set, call logs
  docs/               architecture diagram source
  docker-compose.yml  the whole stack; docker-compose.gpu.yml adds a GPU to Ollama
  requirements.txt    the host environment for the dashboard, MCP server and agent
```

Component details: [Airflow](airflow/README.md), [Streamlit](streamlit/README.md), [MCP and agent](mcp/README.md).

## Running the dashboard outside Docker

The dashboard also runs from `.venv` (step 5). Stop the `dashboard` service first, because both use port 8501:

```powershell
docker compose stop dashboard
.\.venv\Scripts\streamlit run streamlit/app.py --server.address 127.0.0.1
```

Outside Docker it reads the warehouse at `127.0.0.1:5436`. Set `MARKETSIM_POSTGRES_URL` to read another one.
The headless check and the screenshot script run the same way:

```powershell
.\.venv\Scripts\python streamlit/check_app.py
.\.venv\Scripts\python streamlit/take_screenshots.py
```

## Deliverables

| The brief asks for | Where it is |
| --- | --- |
| The Airflow DAG | [`airflow/dags/pipeline.py`](airflow/dags/pipeline.py) |
| Graph view of a successful run, `stream_analytics` expanded | [`airflow/evidence/final/graph_view_t2_clean_2_graph.png`](airflow/evidence/final/graph_view_t2_clean_2_graph.png) and the [full-page shot](airflow/evidence/final/graph_view_t2_clean_2.png) |
| Fail-and-retry evidence: task log, row counts, checksums | [`airflow/evidence/final/`](airflow/evidence/final/): `retry_warehouse_load_try_1.log` and `.json` (failed), `try_2` (retried), and `final_evidence.json`. See [Final evidence](airflow/README.md#final-evidence) |
| Run-twice test inside the DAG | the `checks` task ([`airflow/checks.py`](airflow/checks.py)); results in [`airflow/evidence/checks/`](airflow/evidence/checks/) |
| The Streamlit dashboard | [`streamlit/`](streamlit/) |
| Screenshots of each page and one empty state | [`streamlit/screenshots/`](streamlit/screenshots/) |
| The MCP server | [`mcp/server.py`](mcp/server.py), [`mcp/guard.py`](mcp/guard.py), [`mcp/reader_role.sql`](mcp/reader_role.sql) |
| Its call log and the guard demonstration | [`mcp/logs/calls.jsonl`](mcp/logs/calls.jsonl), [`mcp/logs/guard_demo.txt`](mcp/logs/guard_demo.txt) |
| Bonus 1: eval set with gold SQL, answers, pass rate, failure tags | [`mcp/evals/cases.json`](mcp/evals/cases.json), [`mcp/evals/results/qwen2.5-3b/report.md`](mcp/evals/results/qwen2.5-3b/report.md) |
| Architecture diagram and run instructions | this README; diagram source [`docs/architecture.mmd`](docs/architecture.mmd) |
