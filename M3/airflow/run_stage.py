"""Run one M3 pipeline stage using the existing M1/M2 processing functions."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

from marketsim_m2 import catalog, config, readers
from marketsim_m2.contracts import ContractHalt

CATALOG = "source_catalog.csv"
REPORT = "validation_report.csv"
QUARANTINE = "quarantine.parquet"
COMPLETE = "validation_complete.json"
REFERENCE_OUTPUT = Path("/work/M2_reference_output")


class InjectedWarehouseFailure(ContractHalt):
    """The opt-in retry demonstration failed after writing rows, before commit."""


def ingest(raw_dir: Path, output_dir: Path) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / COMPLETE).unlink(missing_ok=True)
    missing_hashes = set(config.RAW_FILES) - catalog.delivered_hashes(raw_dir).keys()
    if missing_hashes:
        raise ContractHalt(f"SHA256SUMS is missing fingerprints for: {', '.join(sorted(missing_hashes))}")
    saved = output_dir / CATALOG
    table = catalog.build_catalog(raw_dir, previous=catalog.read_catalog(saved),
                                  names=config.RAW_FILES, require_all=True)
    with tempfile.TemporaryDirectory(dir=output_dir) as staging:
        pending = Path(staging) / CATALOG
        catalog.write_catalog(table, pending)
        os.replace(pending, saved)
    print(table[["source_file", "format", "row_count", "matches_delivery"]].to_string(index=False), flush=True)
    return {"stage": "ingest", "status": "passed", "files": len(table), "catalogue": str(saved)}


def _check_sources(raw_dir: Path, table) -> None:
    for row in table.itertuples():
        if catalog.sha256(raw_dir / row.source_file) != row.sha256:
            raise ContractHalt(f"Input changed since ingest: {row.source_file}")


def validate(raw_dir: Path, output_dir: Path) -> dict:
    (output_dir / COMPLETE).unlink(missing_ok=True)
    saved = output_dir / CATALOG
    table = catalog.read_catalog(saved)
    if table is None:
        raise ContractHalt("Run ingest first: source_catalog.csv is missing")
    if table["source_file"].tolist() != list(config.RAW_FILES):
        raise ContractHalt("The saved catalogue must contain every input exactly once, in pack order")
    catalogue_hash = catalog.sha256(saved)
    _check_sources(raw_dir, table)
    results = []
    for name, check in readers.BATCH_DOORS:
        result = check(raw_dir / name)
        results.append(result)
        print(f"validate: {name}: {result.records:,} checked, {result.passed:,} passed, "
              f"{len(result.quarantine):,} quarantined", flush=True)
    catalog.check_counts(table, results)
    _check_sources(raw_dir, table)
    if catalog.sha256(saved) != catalogue_hash:
        raise ContractHalt("The catalogue changed during validation; rerun ingest and validate sequentially")
    report = readers.door_report(results)
    quarantine = readers.door_quarantine(results)
    summary = {"stage": "validate", "status": "passed", "files": len(results),
               "records": int(report["records"].sum()), "passed": int(report["passed"].sum()),
               "quarantined": len(quarantine), "source_catalog_sha256": catalogue_hash}
    with tempfile.TemporaryDirectory(dir=output_dir) as staging:
        staging = Path(staging)
        report.to_csv(staging / REPORT, index=False, lineterminator="\n")
        quarantine.to_parquet(staging / QUARANTINE, index=False)
        summary["validation_report_sha256"] = catalog.sha256(staging / REPORT)
        summary["quarantine_sha256"] = catalog.sha256(staging / QUARANTINE)
        (staging / COMPLETE).write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        # Publish the marker last; its absence means this attempt has no valid handoff.
        for name in (REPORT, QUARANTINE, COMPLETE):
            os.replace(staging / name, output_dir / name)
    return summary


def load_validation(raw_dir: Path, output_dir: Path) -> dict:
    import pandas as pd

    marker = output_dir / COMPLETE
    if not marker.is_file():
        raise ContractHalt("Run validate successfully first: validation_complete.json is missing")
    summary = json.loads(marker.read_text(encoding="utf-8"))
    if summary.get("status") != "passed":
        raise ContractHalt("The saved validation did not pass")
    for name, field in [(CATALOG, "source_catalog_sha256"), (REPORT, "validation_report_sha256"),
                        (QUARANTINE, "quarantine_sha256")]:
        if catalog.sha256(output_dir / name) != summary.get(field):
            raise ContractHalt(f"Validation output changed: {name}; rerun validate")
    table = catalog.read_catalog(output_dir / CATALOG)
    _check_sources(raw_dir, table)
    report = pd.read_csv(output_dir / REPORT, keep_default_na=False)
    quarantine = pd.read_parquet(output_dir / QUARANTINE)
    results = [readers.DoorResult(row.source_file, row.on_failure, int(row.records),
                                 quarantine[quarantine["source_file"] == row.source_file].copy(), 0.0)
               for row in report.itertuples()]
    return {"catalog": table, "door_results": results}


def clean_integrate(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import pipeline

    state = load_validation(raw_dir, output_dir)
    pipeline.stage_flatten(raw_dir, state)
    pipeline.stage_curate(raw_dir, state)
    tables = state["curated"]
    return {"stage": "clean_integrate", "status": "passed",
            "accepted_bars": len(tables["canonical_bars"]), "rejected_records": len(tables["rejects"]),
            "daily_bars": len(tables["daily_bars"]), "flattened_tables": list(state["flattened"])}


def _save_warehouse_attempt(output_dir: Path, summary: dict) -> None:
    # DAG run IDs arrive through an environment variable, never through shell interpolation or paths.
    run_key = hashlib.sha256(summary["run_id"].encode()).hexdigest()[:16]
    folder = output_dir / "warehouse_runs" / run_key
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"attempt_{summary['try_number']}.json"
    with tempfile.TemporaryDirectory(dir=folder) as staging:
        pending = Path(staging) / target.name
        pending.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
        os.replace(pending, target)
    print(f"Warehouse attempt evidence: {target}", flush=True)


def _check_loaded_facts(connection, facts: dict, curated: dict):
    import gc
    import pandas as pd
    from marketsim_m2.warehouse import load

    # Release the full input table before M2 allocates its per-run read-back copies.
    runs = sorted(facts["fact_bar_1m"]["run_id"].unique())
    del facts["fact_bar_1m"], curated["canonical_bars"]
    gc.collect()
    reports = []
    for run in runs:
        facts["fact_bar_1m"] = pd.read_parquet(
            config.DATA_DIR / "curated/pack/canonical_bars.parquet", filters=[("run_id", "=", run)])
        found = load.check_facts(connection, facts, curated)
        found["bar_run_checked"] = run
        reports.append(found)
        del facts["fact_bar_1m"]
        gc.collect()
    return pd.concat(reports, ignore_index=True)


def warehouse_load(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import warehouse
    from marketsim_m2.warehouse import load

    state = load_validation(raw_dir, output_dir)
    curated, flattened = load.saved_tables()
    dimensions = load.dimension_frames(state["catalog"], flattened, curated, raw_dir)
    facts = load.fact_frames(curated, flattened)
    attempt = int(os.environ.get("MARKETSIM_TRY_NUMBER", "1"))
    fail_first = os.environ.get("MARKETSIM_FAIL_WAREHOUSE_ONCE", "false").lower() == "true" and attempt == 1
    summary = {"stage": "warehouse_load", "run_id": os.environ.get("MARKETSIM_RUN_ID", "manual"),
               "try_number": attempt, "failure_requested": fail_first}
    engine = warehouse.engine()
    try:
        warehouse.create_schema(engine)
        summary["before"] = load.snapshot(engine)
        try:
            # Both existing loaders support a connection, so one transaction covers the whole load.
            with engine.begin() as connection:
                print("warehouse_load: loading dimensions and facts in one transaction", flush=True)
                load.load_dimensions(connection, dimensions)
                if not load.round_trip(connection, dimensions)["identical"].all():
                    raise warehouse.WarehouseHalt("Loaded dimensions differ from their source tables")
                report = load.load_facts(connection, facts)
                summary["facts_written"] = {row.table: int(row.inserted) for row in report.itertuples()}
                print(json.dumps({"facts_written": summary["facts_written"]}), flush=True)
                checks = _check_loaded_facts(connection, facts, curated)
                if ((~checks["identical"]) | (checks["broken_links"] > 0)
                        | (checks["rows_without_source"].fillna(0) > 0)).any():
                    raise warehouse.WarehouseHalt("Loaded facts failed M2's read-back checks")
                if fail_first:
                    raise InjectedWarehouseFailure("Deliberate warehouse failure after writes, before commit")
        except InjectedWarehouseFailure:
            summary.update(status="injected_failure", after=load.snapshot(engine))
            summary["rollback_unchanged"] = summary["after"] == summary["before"]
            _save_warehouse_attempt(output_dir, summary)
            if not summary["rollback_unchanged"]:
                raise warehouse.WarehouseHalt("The failed load did not restore the previous warehouse")
            raise
        checks.to_csv(output_dir / "warehouse_checks.csv", index=False, lineterminator="\n")
        summary.update(status="passed", after=load.snapshot(engine))
        _save_warehouse_attempt(output_dir, summary)
        return summary
    finally:
        engine.dispose()


def _stream_offsets(group=None) -> dict:
    from confluent_kafka import Consumer, TopicPartition
    from marketsim_m2.stream import consumer, topics

    reader = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP,
                       "group.id": group or "marketsim-m3-observer", "enable.auto.commit": False})
    try:
        partitions = [TopicPartition(topics.RAW_TOPIC, p) for p in range(topics.PARTITIONS)]
        if group:
            committed = consumer.retry_until_ready(lambda: reader.committed(partitions, timeout=30),
                                                    f"group {group}'s committed offsets")
            return {str(p.partition): p.offset for p in committed}
        return {str(p.partition): reader.get_watermark_offsets(p, timeout=30, cached=False)[1]
                for p in partitions}
    finally:
        reader.close()


def stream_replay(raw_dir: Path, output_dir: Path) -> dict:
    from confluent_kafka import Producer
    from marketsim_m2.stream import producer

    (output_dir / "stream_replay.json").unlink(missing_ok=True)
    (output_dir / "stream_consume.json").unlink(missing_ok=True)
    sender = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "enable.idempotence": True,
                       "acks": "all", "message.timeout.ms": 30000})
    report = producer.replay(sender, path=raw_dir / "stream_bars.json")
    report.update(status="passed", end_offsets=_stream_offsets())
    (output_dir / "stream_replay.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def stream_consume(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import warehouse
    from marketsim_m2.stream import consumer

    replay = json.loads((output_dir / "stream_replay.json").read_text(encoding="utf-8"))
    report = {"status": "passed", "modes": {}}
    for group, watermark in [(consumer.GROUP, False), ("marketsim-t15", True)]:
        sessions = []
        while True:
            result = consumer.run(group=group, watermark=watermark, idle_timeout=2)
            print(json.dumps({"group": group, **result}), flush=True)
            if result.get("status") == "no new replay":
                break
            sessions.append(result)
        committed = _stream_offsets(group)
        # A retry may find no new messages because the prior attempt already committed them.
        if any(committed.get(p, -1) < end for p, end in replay["end_offsets"].items()):
            raise ContractHalt(f"Consumer {group} did not commit through this replay's EOS")
        report["modes"][group] = {"sessions_consumed": sessions, "committed_offsets": committed}
    engine = warehouse.engine()
    try:
        with engine.connect() as connection:
            report["baseline"] = dict(connection.exec_driver_sql("""
                SELECT (SELECT count(*) FROM dw.fact_bar_1m WHERE source_file='stream_bars.json') AS accepted,
                       (SELECT count(*) FROM dw.fact_rejected_record WHERE source_file='stream_bars.json') AS rejected,
                       (SELECT count(*) FROM dw.fact_bar_1m WHERE source_file='stream_bars.json'
                           AND lateness_s > 60) AS late_accepted
            """).mappings().one())
    finally:
        engine.dispose()
    (output_dir / "stream_consume.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def prepare_analysis(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import pipeline, storage

    pipeline.stage_aggregates(raw_dir, {})
    lake = storage.write_lake()
    if not lake["same_rows_as_curated"]:
        raise ContractHalt("Spark's Parquet data differs from the cleaned bars")
    return {"stage": "prepare_analysis", "status": "passed", **lake}


def classify_regimes(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import regime, warehouse

    if regime.main([]):
        raise ContractHalt("M2's regime classification failed")
    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            columns = ["index_log_vol", "stock_log_vol", "spread", "herfindahl", "p_calm", "p_normal", "p_stressed"]
            assignments = ", ".join(f"{c} = round({c}::numeric, 12)::double precision" for c in columns)
            connection.exec_driver_sql(f"UPDATE dw.regime_ours SET {assignments}")
    finally:
        engine.dispose()
    return {"stage": "classify_regimes", "status": "passed"}


def spark_analyses(raw_dir: Path, output_dir: Path) -> dict:
    from marketsim_m2 import warehouse
    from marketsim_m2.spark import run

    if run.main([]):
        raise ContractHalt("M2's Spark analyses failed")
    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            # Spark's unordered floating-point averages drift at ~1e-16; persist these summaries at 12 decimals.
            connection.exec_driver_sql("UPDATE analytics.sector_correlation "
                "SET mean_correlation = round(mean_correlation::numeric, 12)::double precision")
            connection.exec_driver_sql("UPDATE analytics.certification_scorecard "
                "SET value = round(value::numeric, 12)::double precision WHERE stylized_fact = 'crisis_correlation'")
            connection.exec_driver_sql("UPDATE analytics.intraday_profile SET "
                "company_mean_abs_return = round(company_mean_abs_return::numeric, 14)::double precision, "
                "index_mean_abs_return = round(index_mean_abs_return::numeric, 14)::double precision")
            for statement in run.CERTIFICATION:
                connection.exec_driver_sql(statement)
    finally:
        engine.dispose()
    return {"stage": "spark_analyses", "status": "passed", "analyses": len(run.catalogue())}


def metrics(raw_dir: Path, output_dir: Path) -> dict:
    import pandas as pd
    from marketsim_m2 import metrics as existing, warehouse, workflow

    rule = config.M2_DIR / "marketsim_m2/regime.py"
    if not workflow.check_saved_score(REFERENCE_OUTPUT, raw_dir, rule):
        raise ContractHalt("M2's saved one-time regime score is missing")
    record = json.loads((REFERENCE_OUTPUT / "regime_score_record.json").read_text())
    if catalog.sha256(output_dir / "regime_ours.csv") != record["our_labels_sha256"]:
        raise ContractHalt("Recomputed regimes differ from M2's scored labels; refusing to rescore")
    # Copy the same evidence on every attempt, including after an interrupted copy.
    for name in ("regime_score.csv", "regime_confusion.csv", "regime_score_record.json"):
        shutil.copyfile(REFERENCE_OUTPUT / name, output_dir / name)
    if existing.main([]):
        raise ContractHalt("M2's metrics comparison failed")
    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            # Metric 11 repeats Spark's unordered correlation average; retain M1's exact metrics 1–4.
            connection.exec_driver_sql("UPDATE analytics.required_metrics "
                "SET value = round(value::numeric, 12)::double precision WHERE number = 11")
            table = pd.read_sql("SELECT * FROM analytics.required_metrics "
                                "ORDER BY number, metric, run_id, subject", connection)
        table.to_csv(output_dir / "required_metrics.csv", index=False, float_format="%.17g", lineterminator="\n")
    finally:
        engine.dispose()
    return {"stage": "metrics", "status": "passed", "regime_score": "reused M2's one-time evaluation"}


def dashboard_prep(raw_dir: Path, output_dir: Path) -> dict:
    import sqlalchemy as sa
    from marketsim_m2 import warehouse
    from marketsim_m2.warehouse import aggregates

    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE SCHEMA IF NOT EXISTS dashboard")
            connection.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS dashboard.refresh_status (
                    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                    dag_run_id text NOT NULL,
                    data_as_of timestamptz NOT NULL
                )
            """)
            aggregates.build(connection)
            status = connection.execute(sa.text("""
                INSERT INTO dashboard.refresh_status (singleton, dag_run_id, data_as_of)
                VALUES (true, :run_id, clock_timestamp())
                ON CONFLICT (singleton) DO UPDATE
                SET dag_run_id = EXCLUDED.dag_run_id, data_as_of = EXCLUDED.data_as_of
                RETURNING dag_run_id, data_as_of
            """), {"run_id": os.environ.get("MARKETSIM_RUN_ID", "manual")}).mappings().one()
        return {"stage": "dashboard_prep", "status": "passed", **status}
    finally:
        engine.dispose()


def checks(raw_dir: Path, output_dir: Path) -> dict:
    import checks as final_checks

    return final_checks.checks(output_dir)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    stages = {"ingest": ingest, "validate": validate, "clean_integrate": clean_integrate,
              "warehouse_load": warehouse_load, "stream_replay": stream_replay,
              "stream_consume": stream_consume, "prepare_analysis": prepare_analysis,
              "classify_regimes": classify_regimes, "spark_analyses": spark_analyses, "metrics": metrics,
              "dashboard_prep": dashboard_prep, "checks": checks}
    parser.add_argument("stage", choices=stages)
    parser.add_argument("--raw-dir", type=Path, default=config.RAW_DIR)
    # Avoid defaulting to the submitted M2/output if this Docker runner is invoked on the host.
    parser.add_argument("--output-dir", type=Path, default=Path("/work/M2/output"))
    args = parser.parse_args(argv)
    try:
        summary = stages[args.stage](args.raw_dir, args.output_dir)
    except (ContractHalt, OSError, ValueError) as error:
        print(f"{args.stage} failed: {error}", file=sys.stderr, flush=True)
        return 1
    print(json.dumps(summary, indent=2, default=str), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
