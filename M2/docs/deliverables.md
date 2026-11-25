# M2 deliverables and review guide (T25)

Status on 25 November 2026: T0–T26 done. The final clean-clone check passed: one command from a fresh
clone, the full test suite and every notebook; see [the results](clean_clone.md) and the
[ticked deliverables](../README.md#final-checks-and-deliverables-t26).
This index follows the deliverables and grading map in the supplied roadmap;
it is not a fresh verification of the original course brief, whose detailed task sections were
missing from that roadmap copy.

## Run and inspect

From M2, `docker compose up --build` starts services and runs the fourteen-stage workflow.
Read [the run instructions](../README.md#complete-workflow-t24) before repeating it, especially
the memory guidance. To start only interactive services, use
`docker compose up -d --build workbench adminer`.

Start a review with these notebooks, in order:

1. [00_setup](../notebooks/00_setup.ipynb): versions, services and unchanged raw files.
2. [01_contracts](../notebooks/01_contracts.ipynb): record/table checks and broken inputs.
3. [02_warehouse](../notebooks/02_warehouse.ipynb): flattening, catalogue, warehouse and storage.
4. [03_stream](../notebooks/03_stream.ipynb): replay, rejects, restart, late start and the optional cutoff.
5. [04_spark](../notebooks/04_spark.ipynb): skew, regimes, ten analyses, validation and metrics.

Notebooks are executable demonstrations, not read-only reports: some cells send replays or
rewrite results. Read their instructions and avoid running them alongside the workflow.

## Where the requirements are shown

| Deliverable | Tasks | Explanation and implementation | Saved proof |
|---|---|---|---|
| Pydantic record checks, Pandera zone checks, one-reason quarantine and failing input | T2–T4 | [Contracts](../marketsim_m2/contracts/), [quality findings](data_quality_findings.md) | [Door report](../output/door_report.csv), [zone checks](../output/zone_checks.csv), [broken runs](evidence/failing_run.txt), [M1 comparison](../output/curated_vs_m1.csv) |
| Star schema, symbol history and repeatable loads | T7–T10 | [Warehouse model](warehouse_model.md), [schema](../marketsim_m2/warehouse/schema.sql), [load tests](../tests/test_idempotent_load.py) | [Warehouse checks](../output/warehouse_checks.csv), [workflow rerun comparison](evidence/workflow_rerun.json) |
| Partitioned Parquet, CSV benchmark and DuckDB queries | T11 | [Storage report](storage_benchmark.md), [implementation](../marketsim_m2/storage.py) | [Latest benchmark](../output/storage_benchmark.csv), [query plans](evidence/storage_plans.txt) |
| Nested runs/events flattened and source files catalogued | T5–T6 | [Flattening SQL](../marketsim_m2/flatten/), [catalogue code](../marketsim_m2/catalog.py) | [Flattened tables versus M1](../output/flatten_vs_m1.csv), [source catalogue](../output/source_catalog.csv) |
| Kafka producer/consumer, deduplication, rejects, saved progress and late start | T12–T14 | [Streaming guide](streaming.md), [stream code](../marketsim_m2/stream/) | [Late-start evidence](evidence/late_start.json), [recovery test](../tests/test_consumer.py) |
| Optional 60-second watermark and five-minute windows | T15 | [Watermark policy](streaming.md#t15-optional-watermark-and-five-minute-windows) | [Delayed-record proof](evidence/watermark.json), [full replay](evidence/watermark_full_replay.json) |
| Ten persisted Spark analyses, including joins and skew handling; two independently validated | T16–T19, T21 | [Skew](spark_skew.md), [regimes](regime.md), [analysis runner](../marketsim_m2/spark/run.py), [validation](spark_validation.md), [scorecard](certification.md) | [Skew response](../output/spark_skew_response.csv), [validation results](../output/spark_validation.csv) |
| Explained Spark execution plan, before and after the skew response | T20 | [Plan explanation](spark_plan.md) | [Before](evidence/explain_before.txt), [after](evidence/explain_after.txt), [measured effect](../output/spark_plan_effect.csv) |
| All twelve required metrics, with populations and policies | T22 | [Metric definitions](metrics.md), [implementation](../marketsim_m2/metrics.py) | [385 metric rows](../output/required_metrics.csv), [M1 comparison](../output/required_metrics_vs_m1.csv), [one-time score record](../output/regime_score_record.json) |
| Updated data dictionary and decisions with reasons | T25 | [Data dictionary](data_dictionary.md), [warehouse model](warehouse_model.md), this index | [Current workflow status](../output/workflow_status.json) and the task-specific evidence above |
| Optional window-function analysis checked without a window function | T23 | [Window comparison](spark_validation.md), [implementation](../marketsim_m2/spark/window_check.py) | [Comparison result](../output/window_check.csv) |
| One-command execution; final clean-clone proof | T24, T26 | [Workflow runner](../marketsim_m2/workflow.py), [Docker configuration](../docker-compose.yml) | T24: [two passing runs and failure records](evidence/workflow_rerun.json). T26: [fresh clone passed, 25 November](clean_clone.md), [evidence](evidence/t26_signoff.json). |

## Data populations: do not mix these totals

| Population | Accepted | Rejected | Notes |
|---|---:|---:|---|
| Batch minute bars | 4,240,455 | 35,720 | 4,276,175 received bars |
| Batch events | 59 | 3 | 62 received events; total batch rejects are 35,723 |
| Normal July stream | 1,671 | 142 | 1,813 data messages; three Kafka end markers are control messages |
| Optional watermark mode, original replay | 1,671 | 142 | Separate bonus tables/topics; zero watermark rejects and 360 windows |

After batch and normal streaming, the minute fact table contains 4,242,126 rows and the reject
table 35,865 rows. The daily batch table remains 10,926 rows. Identical replays do not multiply
warehouse source rows, but do append another set of Kafka outputs. The delayed-record bonus proof
is a separate four-record experiment; its one late rejection is not added to the full-pack totals.

## Evidence dates and known limits

- T24 passed twice in the existing checkout; fifteen warehouse table counts/fingerprints matched.
  T26's first fresh-clone test (24 November) failed at start-up and in two T9 tests. After those fixes, the final
  check (25 November) found and fixed three more problems, then passed: one command from a fresh clone with all
  fifteen tables matching T24, and 210 of 210 tests with none skipped. Windows clones now check M2 out with LF,
  which the recorded regime fingerprint needs.
- Narrative benchmark/plan reports describe their dated experiments. The workflow regenerates the
  linked CSVs and plans, so latest timings and operator identifiers may differ. Data checks and
  stated numerical tolerances determine correctness, not identical timings or byte-identical plans.
- The held-out regime score is reused only when its recorded fingerprints match. Do not force a
  rescore to make a run pass; see [the metric policy](metrics.md).
- Streaming is a finite-session, single-consumer implementation. Windows finalize at all three
  end markers. The watermark is keyed by run/ticker; it is not Spark's global watermark.
- On the tested 6 GB Docker allocation, a warm repeat ran out of memory. Restart Spark before a
  repeat on that allocation, or provide about 8 GB. Default Spark heap: 1 GB.
- PostgreSQL has a named volume; Kafka currently uses its container filesystem, without a named
  data volume. Restarting that container retains its state; removing/recreating it is not a durable
  Kafka recovery test. `docker compose down -v` also deletes the PostgreSQL volume.

## Open audit findings — recorded, not fixed by T25

1. **Quarantine is filtered too late for some malformed events.** [Flattening](../marketsim_m2/flatten/__init__.py)
   processes all events before excluding quarantined positions; [curation](../marketsim_m2/curate.py)
   also calls M1's reader before filtering. A malformed excluded event can therefore stop the run.
   The supplied pack's results pass, but this broader bad-input behavior needs repair and a real
   malformed-event handover test.
2. **Final database validation follows commit.** The [pipeline](../marketsim_m2/pipeline.py) commits
   fact/aggregate replacements before its final comparisons. A failed comparison stops later work
   but does not restore the prior committed contents. Validation should be inside the transaction.
3. **Parquet replacement removes the old files first.** The [writer](../marketsim_m2/storage.py)
   should validate a temporary replacement before switching to it; interruption can currently leave
   incomplete generated files. Raw inputs remain intact and allow a rebuild.

These findings remain visible for the final review; documenting them does not resolve them or
establish compliance with unseen rubric details. T25 changes documentation only.
