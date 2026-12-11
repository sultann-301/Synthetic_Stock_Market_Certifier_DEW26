# Milestone 3 setup

Use Python 3.11 for the dashboard and MCP tools. The M3 Airflow image also contains
a separate Python environment for the existing M1/M2 pipeline code, keeping its
dependencies separate from Airflow's packages.

## Layout

```text
M3/
  airflow/       Airflow services, DAG and orchestration evidence
  streamlit/     Dashboard pages, charts and database queries
  mcp/           Warehouse tools, query guards and bonus agent
  requirements.txt
```

The dashboard and MCP tools share the Python environment described below. Airflow
keeps its separate Docker runtime. Component notes: [Airflow](airflow/README.md),
[Streamlit](streamlit/README.md), [MCP](mcp/README.md).

## Python environment

From `M3/`, on macOS or Linux:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
```

On Windows PowerShell:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m pip check
```

The requirements include Streamlit and Altair for the dashboard, the official MCP
SDK with its development CLI, SQLGlot for SQL parsing, and the data/database libraries
shared with M2. The `.venv` folder is ignored by Git.

## Dashboard

The M3 stack publishes its warehouse on `127.0.0.1:5436`, so the dashboard and MCP
tools can reach it from `.venv`. The port listens on loopback only, and it differs
from M1's 5434 and M2's 5435. Once the pipeline has run, start the dashboard from `M3/`:

```powershell
.\.venv\Scripts\streamlit run streamlit/app.py --server.address 127.0.0.1
```

See [streamlit/README.md](streamlit/README.md) for the pages, the filters and the
`MARKETSIM_POSTGRES_URL` override.

## Airflow

The pinned image is `apache/airflow:3.4.0-python3.11`. With Docker Desktop running:

```sh
docker pull apache/airflow:3.4.0-python3.11
docker run --rm --network none apache/airflow:3.4.0-python3.11 version
```

The M3 Compose setup and readiness DAG are now available. Follow the
[Airflow walkthrough](airflow/README.md) to start the stack, open the UI and trigger
the service checks. The `marketsim_pipeline` DAG now runs
`ingest -> validate -> clean_integrate -> warehouse_load -> stream_analytics -> metrics -> dashboard_prep`.
The expandable `stream_analytics` group reuses M2's Kafka consumers, regime classifier
and Spark analyses. Dashboard preparation refreshes the existing summaries and saves
the latest successful refresh time. The final checks task is next.

## Ollama

Ollama runs on the host computer and manages models outside this repository.
The current machine already has Ollama installed and downloaded models.

```sh
ollama --version
ollama list
```

The default API address is `http://127.0.0.1:11434` for programs running on the
host. Docker Desktop containers reach it at `http://host.docker.internal:11434`.
Choose a local model from `ollama list` when implementing the bonus agent.
For another machine, install Ollama from <https://ollama.com/download> first.
