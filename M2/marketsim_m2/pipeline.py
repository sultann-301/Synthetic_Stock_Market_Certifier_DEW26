"""The M2 batch pipeline, stage by stage. Each task adds its stage; run them in the workbench:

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

from marketsim_m2 import config, curate, flatten, readers
from marketsim_m2.contracts import ContractHalt
from marketsim_m2.contracts.schemas import ZoneHalt

STAGES = ("door", "flatten", "curate")


def _is_real(raw_dir: Path) -> bool:
    return Path(raw_dir).resolve() == config.RAW_DIR.resolve()


def _out_dir(stage: str, raw_dir: Path) -> Path:
    folder = config.DATA_DIR / stage / ("pack" if _is_real(raw_dir) else Path(raw_dir).name)
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def stage_door(raw_dir: Path, state: dict) -> None:
    """T3: every record of the seven batch files through its contract; a report and the quarantine."""
    if (Path(raw_dir) / "SHA256SUMS").is_file():
        from marketsim.cleaning import check_raw_files  # M1's own check (T0)

        changed = check_raw_files(Path(raw_dir)).query("not unchanged")
        if not changed.empty:
            raise readers.DoorHalt(f"raw files differ from SHA256SUMS: {', '.join(changed['file'])}")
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
