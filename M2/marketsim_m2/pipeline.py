"""The M2 batch pipeline, stage by stage: catalog, door, flatten, curate, dimensions, facts, aggregates, parquet.
Each task adds its stage; run them in the workbench:

    docker compose exec workbench python -m marketsim_m2.pipeline                 every stage built so far
    docker compose exec workbench python -m marketsim_m2.pipeline --stage door    the stages up to this one
    ... --raw-dir data/broken_pack                                                 another raw zone (T4)

Exit code 0 means every stage finished; 1 means a contract stopped the run, with the reason printed.
Committed outputs (M2/output) are written only from the real raw zone, M1/data/raw, so a run on a
test folder never changes them; its tables go to M2/data/<stage>/<folder name>/ instead.
"""
import argparse
import sys
import time
from pathlib import Path

from marketsim_m2 import catalog, config, curate, flatten, readers
from marketsim_m2.contracts import ContractHalt
from marketsim_m2.contracts.schemas import ZoneHalt
from marketsim_m2.warehouse import WarehouseHalt

STAGES = ("catalog", "door", "flatten", "curate", "dimensions", "facts", "aggregates", "parquet")


def _is_real(raw_dir: Path) -> bool:
    return Path(raw_dir).resolve() == config.RAW_DIR.resolve()


def _out_dir(stage: str, raw_dir: Path) -> Path:
    folder = config.DATA_DIR / stage / ("pack" if _is_real(raw_dir) else Path(raw_dir).name)
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def stage_catalog(raw_dir: Path, state: dict) -> None:
    """T6: every source file catalogued before anything reads it; its hash checked against SHA256SUMS."""
    started = time.perf_counter()
    real = _is_real(raw_dir)
    table = catalog.build_catalog(raw_dir, previous=catalog.read_catalog() if real else None, require_all=real)
    shown = table[["source_file", "format", "size_bytes", "row_count", "matches_delivery", "ingested_at_utc"]]
    print("\n".join("  " + line for line in shown.to_string(index=False).splitlines()))
    if real:
        catalog.write_catalog(table)
    print(f"  catalog: {len(table)} files, {int(table['size_bytes'].sum()):,} bytes hashed "
          f"in {time.perf_counter() - started:.1f} s")
    state["catalog"] = table


def stage_door(raw_dir: Path, state: dict) -> None:
    """T3: every record of the seven batch files through its contract; a report and the quarantine.

    The raw files were already checked against SHA256SUMS by the catalog stage (T6), which also
    counted each file's records; the door's counts must agree with the catalogue's.
    """
    started = time.perf_counter()
    results = []
    for name, door in readers.BATCH_DOORS:
        result = door(Path(raw_dir) / name)
        results.append(result)
        print(f"  {name:<22} {result.records:>10,} records  {result.passed:>10,} passed  "
              f"{len(result.quarantine):>6,} quarantined  {result.seconds:6.1f} s")
    report = readers.door_report(results)
    quarantine = readers.door_quarantine(results)
    quarantine.to_parquet(_out_dir("door", raw_dir) / "quarantine.parquet", index=False)
    if _is_real(raw_dir):
        config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        report.to_csv(config.OUTPUT_DIR / "door_report.csv", index=False, lineterminator="\n")
    print(f"  door: {int(report['records'].sum()):,} records checked, {len(quarantine):,} quarantined "
          f"in {time.perf_counter() - started:.1f} s")
    catalog.check_counts(state["catalog"], results)
    print("  every file's record count equals the catalogue's")
    state["door_results"] = results


def stage_flatten(raw_dir: Path, state: dict) -> None:
    """T5: the runs, the events and the symbol history flattened in DuckDB, for dim_run, fact_event and symbol_history."""
    started = time.perf_counter()
    tables = flatten.flatten(raw_dir, state["door_results"])
    flatten.write_flattened(tables, _out_dir("flattened", raw_dir))
    print("  " + ", ".join(f"{table} {len(frame):,} rows" for table, frame in tables.items())
          + f" ({time.perf_counter() - started:.1f} s)")
    if _is_real(raw_dir):
        comparison = flatten.compare_with_m1(tables, raw_dir)
        comparison.drop(columns=[c for c in ["difference"] if c in comparison]).to_csv(
            config.OUTPUT_DIR / "flatten_vs_m1.csv", index=False, lineterminator="\n")
        if not comparison["equal"].all():
            print(comparison.to_string(index=False))
            raise flatten.FlattenHalt("DuckDB's tables differ from M1's pandas tables (see above)")
        print("  every flattened table equals M1's pandas table: same columns, types and values")
    state["flattened"] = tables


def stage_curate(raw_dir: Path, state: dict) -> None:
    """T4: M1's cleaning on the admitted rows, with a Pandera contract at each zone hand-over."""
    started = time.perf_counter()
    tables = curate.curate(raw_dir, state["door_results"])
    report = tables["zone_report"]
    print(report.to_string(index=False))
    pointing = catalog.check_points_back(state["catalog"], {"canonical_bars": tables["canonical_bars"],
                                                            "rejects": tables["rejects"]})
    print("  every curated row points at a catalogued file: "
          + ", ".join(f"{row.table} -> {row.source_file} {row.rows:,}" for row in pointing.itertuples()))
    curate.write_curated(tables, _out_dir("curated", raw_dir))
    if _is_real(raw_dir):
        report.to_csv(config.OUTPUT_DIR / "zone_checks.csv", index=False, lineterminator="\n")
        comparison = curate.compare_with_m1(tables)
        comparison.drop(columns=[c for c in ["difference"] if c in comparison]).to_csv(
            config.OUTPUT_DIR / "curated_vs_m1.csv", index=False, lineterminator="\n")
        print(comparison.to_string(index=False))
        if not comparison["equal"].all():
            raise ZoneHalt("the curated tables differ from M1's committed outputs (see above)")
        print("  every curated table equals M1/output")
    print(f"  curate: done in {time.perf_counter() - started:.0f} s")
    state["curated"] = tables


def stage_dimensions(raw_dir: Path, state: dict) -> None:
    """T8: the catalogue and the dimensions upserted into the warehouse; loading twice changes nothing.

    The warehouse is built only from the delivered pack, so a run on a test folder stops before it.
    """
    if not _is_real(raw_dir):
        print("  skipped: the warehouse is loaded only from the real raw zone (M1/data/raw)")
        return
    from marketsim_m2 import warehouse
    from marketsim_m2.warehouse import load

    started = time.perf_counter()
    frames = load.dimension_frames(state["catalog"], state["flattened"], state["curated"], raw_dir)
    missing = load.missing_dimension_keys(frames, state["curated"])
    if missing:
        raise WarehouseHalt(f"the curated facts use keys no dimension holds: {missing}")
    engine = warehouse.engine()
    try:
        warehouse.create_schema(engine)
        with engine.begin() as connection:
            report = load.load_dimensions(connection, frames)
            checked = load.round_trip(connection, frames)
            if not checked["identical"].all():
                raise WarehouseHalt("a dimension read back from PostgreSQL differs from what was loaded:\n"
                                    + checked.to_string(index=False))
        print("\n".join("  " + line for line in report.to_string(index=False).splitlines()))
    finally:
        engine.dispose()
    print(f"  dimensions: {int(report['rows'].sum()):,} rows in {len(report)} tables, each read back identical; "
          f"every key the curated facts use is there ({time.perf_counter() - started:.1f} s)")
    state["dimension_frames"] = frames


def stage_facts(raw_dir: Path, state: dict) -> None:
    """T9: replace and validate the batch's five fact slices in one transaction (zone 3).

    Loading twice gives the same database: each fact's checksum is compared with the one before the load.
    Like the dimensions, the facts are loaded only from the delivered pack.
    """
    if not _is_real(raw_dir):
        print("  skipped: the warehouse is loaded only from the real raw zone (M1/data/raw)")
        return
    from marketsim_m2 import warehouse
    from marketsim_m2.warehouse import load

    started = time.perf_counter()
    frames = load.fact_frames(state["curated"], state["flattened"])
    tables = [table for table, _, _ in load.FACTS]
    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            before = load.checksums(connection, tables)
            report = load.load_facts(connection, frames)
            loaded = time.perf_counter() - started
            checks = load.check_facts(connection, frames, state["curated"])
            failed = checks[~checks["identical"] | (checks["broken_links"] > 0)
                            | (checks["rows_without_source"].fillna(0) > 0)]
            if len(failed):
                raise WarehouseHalt("a fact read back from PostgreSQL is wrong:\n" + failed.to_string(index=False))
            after = load.checksums(connection, tables)
            report["same_as_before"] = report["table"].map(lambda table: "yes" if after[table] == before[table] else "no")
        print("\n".join("  " + line for line in report.to_string(index=False).splitlines()))
    finally:
        engine.dispose()
    print("\n".join("  " + line for line in checks.drop(columns="difference").to_string(index=False).splitlines()))
    checks.to_csv(config.OUTPUT_DIR / "warehouse_checks.csv", index=False, lineterminator="\n")
    print(f"  facts: {int(report['rows'].sum()):,} rows in {len(report)} tables, replaced in one transaction "
          f"({loaded:.0f} s); each read back identical, zone 3 passed, every link holds, every row names its "
          f"source ({time.perf_counter() - started:.0f} s)")


def stage_aggregates(raw_dir: Path, state: dict) -> None:
    """T10: the aggregates rebuilt in SQL from the facts; metrics 1 to 4 must equal M1's exactly."""
    if not _is_real(raw_dir):
        print("  skipped: the warehouse is loaded only from the real raw zone (M1/data/raw)")
        return
    from marketsim_m2 import warehouse
    from marketsim_m2.warehouse import aggregates

    started = time.perf_counter()
    engine = warehouse.engine()
    try:
        with engine.begin() as connection:
            report = aggregates.build(connection)
            found = aggregates.checks(connection)
            comparison = aggregates.compare_with_m1(connection)
            problems = {name: count for name, count in found.items() if name != "days" and count}
            if problems:
                raise WarehouseHalt(f"the aggregates disagree with the facts: {problems}")
            if not comparison["equal"].all():
                raise WarehouseHalt("a metric differs from M1's:\n" + comparison[~comparison["equal"]].to_string(index=False))
        print("\n".join("  " + line for line in report.to_string(index=False).splitlines()))
    finally:
        engine.dispose()
    comparison.to_csv(config.OUTPUT_DIR / "metrics_vs_m1.csv", index=False, lineterminator="\n")
    shown = comparison[comparison["run_id"] == "ALL"][["metric", "numerator", "denominator", "value", "equal"]]
    print("\n".join("  " + line for line in shown.to_string(index=False).splitlines()))
    print(f"  aggregates: rebuilt in one transaction; the vendor comparison done again in SQL agrees with M1's on all "
          f"{found['days']:,} days; all {len(comparison)} metric rows equal M1's exactly "
          f"({time.perf_counter() - started:.1f} s)")


def stage_parquet(raw_dir: Path, state: dict) -> None:
    """T11: the curated bars written as partitioned Parquet (the chosen layout) for Spark, in data/lake/.

    It reads the curated bars the curate stage saved, and checks that the lake holds exactly them.
    Like the warehouse, the lake is built only from the delivered pack.
    """
    if not _is_real(raw_dir):
        print("  skipped: the lake is written only from the real raw zone (M1/data/raw)")
        return
    from marketsim_m2 import storage

    written = storage.write_lake()
    if not written["same_rows_as_curated"] or written["rows"] != len(state["curated"]["canonical_bars"]):
        raise ZoneHalt(f"the lake does not hold the curated bars: {written}")
    print(f"  parquet: {written['rows']:,} bars in {written['files']} files, {written['size_mb']} MB "
          f"({storage.layout(storage.CHOSEN).label}), at "
          f"{written['path'].relative_to(config.M2_DIR).as_posix()}; the same rows as the curated table "
          f"({written['seconds']:.0f} s)")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run the MarketSim M2 batch pipeline.")
    parser.add_argument("--stage", choices=STAGES, help="run the stages up to and including this one (default: all)")
    parser.add_argument("--raw-dir", type=Path, default=config.RAW_DIR, help="the raw zone to read (default: M1/data/raw)")
    args = parser.parse_args(argv)
    last = STAGES.index(args.stage) if args.stage else len(STAGES) - 1
    state = {}
    try:
        for stage in STAGES[:last + 1]:
            print(f"stage {stage}:", flush=True)
            globals()[f"stage_{stage}"](args.raw_dir, state)
    except ContractHalt as halt:
        print(f"STOPPED by a contract: {halt}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
