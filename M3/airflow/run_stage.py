"""Run one M3 pipeline stage using the existing M1/M2 processing functions."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

from marketsim_m2 import catalog, config, readers
from marketsim_m2.contracts import ContractHalt

CATALOG = "source_catalog.csv"
REPORT = "validation_report.csv"
QUARANTINE = "quarantine.parquet"
COMPLETE = "validation_complete.json"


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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    stages = {"ingest": ingest, "validate": validate, "clean_integrate": clean_integrate,
              "warehouse_load": warehouse_load}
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
