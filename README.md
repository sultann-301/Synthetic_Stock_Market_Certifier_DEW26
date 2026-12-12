# ya_hanana_ya_sa3dena_m3lomtak_di_3ndena_fintech

MarketSim: certifying a synthetic stock market. Data Engineering (CSEN 1095), Winter 2026.

| Folder | Milestone | Status |
|---|---|---|
| [`M1/`](M1/) | Sources, containers, cleaning | Done, submitted 19 October 2026 |
| [`M2/`](M2/) | Contracts, warehouse, storage, Kafka, Spark | Latest workflow completed; [verification and open issues](M2/README.md#verification). Due 27 November 2026 |
| [`M3/`](M3/) | Airflow orchestration, Streamlit dashboard, MCP server and analyst agent | Done; [architecture and run instructions](M3/README.md). Due 12 December 2026 |

Each milestone folder has its own README with setup and run instructions. M2 builds on M1 without
changing it: it reads the course pack from `M1/data/raw` and imports M1's cleaning module, so
nothing inside `M1/` is edited after its submission.

For M2, start with the [README](M2/README.md) for setup and evidence, then read
the [report](M2/docs/report.md) for the results. Metric definitions, design choices and
open findings are linked there as references.

For M3, the [README](M3/README.md) has the architecture diagram, the steps from a clean clone
(`docker compose up`, trigger the DAG, open the dashboard) and a table of every deliverable.
