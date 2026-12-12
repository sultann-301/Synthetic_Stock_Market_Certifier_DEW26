# Milestone 3: orchestration, dashboard and agents

M3 adds no new data. One Airflow DAG runs the M1 and M2 pipeline end to end. A Streamlit dashboard shows the
certification results from the warehouse, and an MCP server lets an agent query that warehouse safely. Everything
runs in one Docker Compose stack, except the MCP server and the agent, which run from a local Python environment.

## Architecture

```mermaid
flowchart TB
    subgraph SRC["1 · Course pack: M1/data/raw (read-only)"]
        direction LR
        RAW["bars_1m.parquet<br/>events.json<br/>sim_runs.json<br/>symbols.csv<br/>+ 5 more files"]
        SB["stream_bars<br/>.json (Kafka)"]
    end

    subgraph AF["2 · Airflow 3.4 · DAG marketsim_pipeline · every task runs run_stage.py → M1/M2 code"]
        direction LR
        ING["ingest"] --> VAL["validate"] --> CI["clean_integrate"] --> WL["warehouse_load<br/>retries 2 × 10 s<br/>FAIL_ONCE test"]
        WL --> SA
        subgraph SA["stream_analytics"]
            direction TB
            CT["create_topics"] --> RP["replay"] --> CO["consume"] --> PA["prepare_analysis"] --> CR["classify_regimes"] --> SP["spark_analyses"]
        end
        SA --> MET["metrics"] --> DP["dashboard_prep"] --> CHK["checks<br/>run-twice test<br/>+ checksums"]
    end

    subgraph STORE["3 · Storage and engines (docker compose)"]
        direction LR
        FILES[("Task files<br/>2 volumes<br/>curated Parquet")]
        KAFKA[["Kafka<br/>marketsim.bars<br/>replay →<br/>consume"]]
        SPARK[["Spark Connect<br/>:15002<br/>spark_analyses"]]
        PG[("PostgreSQL<br/>:5436<br/>dw · analytics<br/>stream<br/>dashboard")]
        EV["evidence/checks/<br/>from checks"]
        FILES --> SPARK -- "analytics.*" --> PG
        KAFKA -- "stream.*" --> PG
    end

    subgraph USE["4 · Readers of the warehouse"]
        direction LR
        DASH["Streamlit<br/>dashboard :8501<br/>read-only"]
        MCP["MCP server<br/>3 tools<br/>sqlglot guard<br/>read-only role<br/>200 rows · 5 s"]
        LOG["calls.jsonl<br/>call log"]
        AGENT["Analyst agent<br/>+ eval set"]
        OLLAMA["Ollama :11434<br/>qwen2.5:3b"]
        MCP --> LOG
        AGENT <-- "MCP" --> MCP
        AGENT <-- "chat" --> OLLAMA
    end

    SRC -- "read by tasks" --> AF
    AF -- "files, loads" --> STORE
    STORE -- "read-only" --> USE
```

The source of this diagram is [`docs/architecture.mmd`](docs/architecture.mmd). How it maps to the code:

- **The DAG** is [`airflow/dags/pipeline.py`](airflow/dags/pipeline.py). Every task is a `BashOperator` that runs
  [`airflow/run_stage.py <stage>`](airflow/run_stage.py) in the pipeline's own Python environment. That script
  calls the existing M1 and M2 functions, which are mounted read-only. Tasks hand data to each other through
  files in two Docker volumes and through warehouse tables, never through XCom.
- **Who writes what:** `warehouse_load` loads the `dw` dimensions and facts in one transaction; `replay`
  sends `stream_bars.json` to Kafka and `consume` writes it to `dw.fact_bar_1m` and `stream.*`;
  `prepare_analysis` writes the curated Parquet lake that Spark reads read-only; `classify_regimes` writes
  `dw.regime_ours`; `spark_analyses` writes `analytics.*` through Spark Connect; `metrics` writes
  `analytics.required_metrics`; `dashboard_prep` refreshes the `dw` summaries and `dashboard.refresh_status`
  ("data as of"); `checks` writes its snapshots to `airflow/evidence/checks/`.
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
`dashboard_prep` task finished. Before the first DAG run, the dashboard says that the warehouse has no pipeline
results yet: reload it once the run has succeeded.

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
  generator/          Bonus 2: a seeded market generator, a broken one, and their certification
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
| Bonus 2: certify a generator: real and broken generator, scorecards, verdicts, seed proof | [`generator/`](generator/README.md): [`generator.py`](generator/generator.py), [`results/`](generator/results/), [`tests/`](generator/tests/test_generator.py) |
