"""MarketSim Milestone 2: contracts, warehouse, storage, Kafka and Spark.

M2 builds on Milestone 1 without changing it. It reads the course pack from M1/data/raw,
read-only, and imports M1's cleaning module, `marketsim`, so the batch pipeline and the stream
follow exactly the same rules. Importing this package makes `import marketsim` work.

Each task adds its row to this map when it is built; the full plan is the M2 roadmap.

Task  Step                                        Files
T0    folder layout, environment, setup checks    config.py, setup_checks.py, notebooks/00_setup.ipynb
T1    the Docker stack and its checks             ../docker-compose.yml, ../Dockerfile, ../spark/Dockerfile,
                                                  config.py (addresses), setup_checks.py (service checks)
T2    record models and rejection vocabulary     contracts/records.py, contracts/reasons.py,
                                                  ../tests/test_contracts.py
T3    the door: every record checked as read      readers.py, pipeline.py (stage door), contracts/reasons.py
                                                  (door_reason), ../notebooks/01_contracts.ipynb
T4    whole tables between zones; broken input    contracts/schemas.py, curate.py, pipeline.py (stage curate),
                                                  broken_pack.py, ../docs/evidence/failing_run.txt
T5    runs, events and history flattened in DuckDB flatten/runs.sql, events.sql, symbol_history.sql,
                                                  flatten/__init__.py, pipeline.py (stage flatten),
                                                  ../notebooks/02_warehouse.ipynb
T6    the source-file catalogue                   catalog.py, pipeline.py (stage catalog, first),
                                                  ../output/source_catalog.csv
T7    the star schema                             warehouse/schema.sql, warehouse/__init__.py,
                                                  ../docs/warehouse_model.md
T8    the catalogue and dimensions, loaded         warehouse/load.py, warehouse/schema.sql (view trading_minute),
                                                  pipeline.py (stage dimensions)
T9    the facts, loaded idempotently; run twice    warehouse/load.py (facts, read-back, zone 3), warehouse/measure.py,
                                                  pipeline.py (stage facts), ../tests/test_idempotent_load.py,
                                                  ../output/warehouse_checks.csv, ../docs/evidence/load_methods.csv
T10   aggregates and metrics 1 to 4, in SQL       warehouse/aggregates.sql, warehouse/aggregates.py,
                                                  warehouse/schema.sql (views expected_bars, vendor_comparison),
                                                  pipeline.py (stage aggregates), ../tests/test_aggregates.py,
                                                  ../output/metrics_vs_m1.csv
T11   partitioned Parquet, CSV benchmark, DuckDB  storage.py, pipeline.py (stage parquet), ../tests/test_storage.py,
                                                  ../output/storage_benchmark.csv, ../docs/storage_benchmark.md
T12   Kafka topics and lossless source replay    stream/topics.py, stream/producer.py,
                                                  ../tests/test_producer.py, ../notebooks/03_stream.ipynb
T13   consume, clean, persist and resume          stream/consumer.py, stream/cleaning.py, stream/schema.sql,
                                                  ../tests/test_consumer.py, ../docs/streaming.md
T14   late-start and saved-progress experiment   ../tests/test_late_start.py, ../docs/evidence/late_start.json,
                                                  ../notebooks/03_stream.ipynb, ../docs/streaming.md
T15   optional watermark and five-minute windows stream/windows.py, stream/consumer.py, stream/schema.sql,
                                                  ../tests/test_windows.py, ../docs/evidence/watermark.json
T16   Spark reads the data; where activity        spark/session.py, spark/skew.py, config.py (SPARK_UI_URL),
      concentrates, and the broadcast response    ../tests/test_spark_skew.py, ../notebooks/04_spark.ipynb,
                                                  ../output/spark_skew_*.csv, ../docs/spark_skew.md,
                                                  ../docs/evidence/spark_skew_plans.txt
T17   our own regime classification             regime.py, warehouse/schema.sql (dw.regime_ours),
                                                  ../docker-compose.yml, ../.env.example (SPARK_DRIVER_MEMORY),
                                                  ../tests/test_regime_no_labels.py, ../tests/test_aggregates.py,
                                                  ../output/regime_ours.csv, ../output/regime_checks.csv,
                                                  ../docs/regime.md, ../notebooks/04_spark.ipynb
T18   five analyses in the DataFrame API          spark/analyses_df.py, spark/run.py, ../tests/test_analyses_df.py,
                                                  ../notebooks/04_spark.ipynb (sections 10 to 15)
T19   five analyses in Spark SQL; the scorecard   spark/analyses_sql.py, spark/run.py (S1 to S5, dw.run_certification),
                                                  ../tests/test_analyses_sql.py, ../docs/certification.md,
                                                  ../notebooks/04_spark.ipynb (sections 16 to 21)
T20   S3's physical plan explained              spark/plan.py, spark/analyses_df.py (broadcast switch),
                                                  ../tests/test_spark_plan.py, ../docs/spark_plan.md,
                                                  ../docs/evidence/explain_before.txt, explain_after.txt,
                                                  ../output/spark_plan_effect.csv, ../notebooks/04_spark.ipynb (22, 23)
T21   two analyses validated independently      validate.py, ../tests/test_validate.py, ../docs/spark_validation.md,
                                                  ../output/spark_validation.csv, ../output/spark_validation_sample.csv,
                                                  ../notebooks/04_spark.ipynb (section 24)
T22   the twelve required metrics; metric 12    metrics.py, ../tests/test_metrics.py, ../docs/metrics.md,
      scored once                                 ../output/required_metrics*.csv, ../output/regime_score*.*,
                                                  ../output/regime_confusion.csv, ../notebooks/04_spark.ipynb (25, 26)
T23   bonus: rolling correlation without        spark/analyses_df.py (rolling_correlation_without_window),
      a window                                    spark/window_check.py, ../tests/test_window_check.py,
                                                  ../output/window_check.csv, ../docs/spark_validation.md (section T23)
T24   one-command sequential Docker workflow    workflow.py, ../docker-compose.yml, ../tests/test_workflow.py,
                                                  ../output/workflow_status.json
T25   documentation and deliverables index      ../docs/deliverables.md, ../docs/data_dictionary.md,
                                                  ../docs/warehouse_model.md, ../README.md
T26   clean-clone/full-suite verification        ../docs/clean_clone.md, ../docs/evidence/t26_verification.json;
      fixes (25 Nov): Kafka start-up retry       stream/consumer.py (retry_until_ready), ../tests/test_kafka_readiness.py,
      and stream-aware T9 tests                   ../tests/test_idempotent_load.py
      final checks (25 Nov): one image build,    ../docker-compose.yml, ../../.gitattributes (M2/** eol=lf),
      LF checkout, T9 test transaction            ../tests/test_idempotent_load.py, ../docs/evidence/t26_signoff.json,
      (clean clone passed)                        ../README.md (deliverables checklist)
"""
from marketsim_m2 import config

config.add_m1_to_path()
