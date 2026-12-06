"""Run one M3 pipeline stage using the existing M1/M2 processing functions."""
import argparse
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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    stages = {"ingest": ingest, "validate": validate, "clean_integrate": clean_integrate}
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
    print(json.dumps(summary, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
