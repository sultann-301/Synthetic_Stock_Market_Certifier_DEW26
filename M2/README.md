# MarketSim Milestone 2

M2 validates the course pack, loads a PostgreSQL warehouse, replays a session through Kafka,
and uses Spark to certify three synthetic markets. It reads `M1/data/raw` and imports M1's
cleaning module without changing M1.

**Start with the [report](docs/report.md)** for the results and explanations. Use the
[metrics](docs/metrics.md), [data dictionary](docs/data_dictionary.md), and
[findings](docs/data_quality_findings.md) when you need a specific definition or issue.

## Run

From `M2/`, with Docker Desktop running and about 8 GB allocated:

```sh
docker compose up --build
```

No `.env` is needed: defaults are in [docker-compose.yml](docker-compose.yml). The workflow waits
for PostgreSQL, Kafka and Spark, then runs fourteen stages. It ends with `COMPLETE` or `STOPPED`;
[workflow_status.json](output/workflow_status.json) records stage exits and timings. Supporting
services stay available afterward.

```sh
docker compose logs -f workflow        # follow progress
docker compose up workflow            # repeat the workflow
docker compose up -d --build workbench adminer  # interactive services only
docker compose down                   # stop services, retain PostgreSQL data
```

For automation, add `--exit-code-from workflow` to `docker compose up --build`. Run workflows,
consumers and notebook executions sequentially. Replays append Kafka messages; stable source keys
prevent duplicate warehouse facts. PostgreSQL uses a named volume; Kafka has no named data volume.
`docker compose down -v` deletes PostgreSQL data too. On a 6 GB allocation, restart Spark before
a repeat (`docker compose restart spark`) to release its resident heap. Default Spark heap: 1 GB.

Jupyter: [localhost:8888](http://localhost:8888/lab?token=marketsim), default token `marketsim`.
Adminer: [localhost:8082](http://localhost:8082), system PostgreSQL, server `postgres`, default
user/password/database `marketsim`. Spark UI: [localhost:4041](http://localhost:4041).

## Requirements and evidence

| Requirement | Implementation and saved proof |
|---|---|
| Record and zone contracts; failing input | [Contracts](marketsim_m2/contracts/), [door](output/door_report.csv), [zones](output/zone_checks.csv), [failure log](docs/evidence/failing_run.txt) |
| Star schema, history and repeatable loads | [Model](docs/data_dictionary.md#warehouse-model), [DDL](marketsim_m2/warehouse/schema.sql), [run-twice test](tests/test_idempotent_load.py), [read-back](output/warehouse_checks.csv) |
| Parquet versus CSV; DuckDB queries | [Storage](marketsim_m2/storage.py), [benchmark](output/storage_benchmark.csv), [query plans](docs/evidence/storage_plans.txt) |
| DuckDB flattening and source catalogue | [SQL](marketsim_m2/flatten/), [M1 comparison](output/flatten_vs_m1.csv), [catalogue](output/source_catalog.csv) |
| Kafka and late-start proof | [Stream code](marketsim_m2/stream/), [late-start evidence](docs/evidence/late_start.json) |
| Ten persisted Spark analyses; skew response | [Runner](marketsim_m2/spark/run.py), [analysis tables](docs/data_dictionary.md#analytics-tables), [response](output/spark_skew_response.csv) |
| Explained plan and independent validation | [Report](docs/report.md#spark-analyses-and-plan), [plans](docs/evidence/explain_after.txt), [validation](output/spark_validation.csv) |
| Twelve metrics and their policies | [Definitions and values](docs/metrics.md), [full results](output/required_metrics.csv), [M1 comparison](output/required_metrics_vs_m1.csv) |
| Watermark and window bonuses | [Delayed record](docs/evidence/watermark.json), [window comparison](output/window_check.csv) |

## Verification

The latest [targeted verification](docs/evidence/fixes_2_3.json) passes dimensions, facts/zone 3
and aggregates with validation before commit, preserving all 17 warehouse tables' counts/checksums.
Metrics were regenerated: **388 CSV/database rows**, including three new company volume ratios;
the original 385 agree within 1e-12. All **33 focused tests pass, none skipped**, including injected
rollback failures and independent DuckDB volume checks. Notebook examples use the same transactions;
stale affected outputs were cleared. The full workflow and complete notebooks were not rerun.

On **27 November 2026**, all fourteen stage commands returned 0 in 490.5 seconds. The
[read-back review](docs/evidence/results_review_2026-11-27.json) confirms 385 metric rows and the
refreshed scorecard. The original broken-input freshness test exited `-9`; a subsequent
[rerun with 8 GB](docs/evidence/broken_input_rerun.json) verifies both intended contract failures,
each with exit 1 and its expected diagnostic. The wrapper still needs automatic result checks.
Fixed pacing was subsequently verified in
[20 focused tests](docs/evidence/replay_pacing.json), including an isolated live Kafka replay.
The subsequent [Kafka-only rerun](docs/evidence/kafka_rerun.json) passed all three stream/proof stages
with unchanged warehouse checksums. See
[open findings](docs/data_quality_findings.md#open-implementation-findings).

The separate **25 November** [clean-clone evidence](docs/evidence/t26_signoff.json) records
210 passing tests, none skipped, and all five notebooks executed (118 code cells). Those checks
were not rerun by the latest workflow. Earlier attempts remain in
[verification evidence](docs/evidence/t26_verification.json).

For demonstrations, open notebooks `00_setup` through `04_spark` in order. They execute code and
can send replays or replace results. To run the default test suite in the workbench:

```sh
docker compose exec workbench python -m unittest discover -s tests
```

Live Kafka tests additionally require their `T12_KAFKA_TEST` through `T15_KAFKA_TEST` flags;
the plain command skips those opt-in cases.

Replay defaults to 100 data messages/second. For a slower demonstration, append a replay with:

```sh
docker compose exec workbench python -m marketsim_m2.stream.producer --rate 10
```
