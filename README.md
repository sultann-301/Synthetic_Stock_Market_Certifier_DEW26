# ya_hanana_ya_sa3dena_m3lomtak_di_3ndena_fintech

MarketSim: certifying a synthetic stock market. Data Engineering (CSEN 1095), Winter 2026.

| Folder | Milestone | Status |
|---|---|---|
| [`M1/`](M1/) | Sources, containers, cleaning | Done, submitted 19 October 2026 |
| [`M2/`](M2/) | Contracts, warehouse, storage, Kafka, Spark | Done: T0–T26; a fresh clone runs with one command and all tests pass ([final checks](M2/README.md#final-checks-and-deliverables-t26)). Due 27 November 2026 |
| `M3/` | Dashboard and agent | Not started |

Each milestone folder has its own README with setup and run instructions. M2 builds on M1 without
changing it: it reads the course pack from `M1/data/raw` and imports M1's cleaning module, so
nothing inside `M1/` is edited after its submission.

For M2, start with the [deliverables and review guide](M2/docs/deliverables.md), then follow
the [one-command run instructions](M2/README.md#complete-workflow-t24). The guide distinguishes
verified results from the remaining checks and open audit findings.
