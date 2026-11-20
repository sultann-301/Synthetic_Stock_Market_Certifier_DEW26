"""The M2 batch pipeline, stage by stage. Each task adds its stage; run them in the workbench:

    docker compose exec workbench python -m marketsim_m2.pipeline                 every stage built so far
    docker compose exec workbench python -m marketsim_m2.pipeline --stage door    one stage
    ... --raw-dir tests/fixtures/broken_pack                                       another raw zone (T4)

Exit code 0 means every stage finished; 1 means a contract stopped the run, with the reason printed.
Committed outputs (M2/output) are written only from the real raw zone, M1/data/raw, so a run on a
test folder never changes them.
"""
import argparse
import sys
import time
from pathlib import Path

from marketsim_m2 import config, readers

STAGES = ("door",)


def stage_door(raw_dir: Path) -> dict:
    """T3: every record of the seven batch files through its contract; a report and the quarantine."""
    real = Path(raw_dir).resolve() == config.RAW_DIR.resolve()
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

    out_dir = config.DATA_DIR / "door" / ("pack" if real else Path(raw_dir).name)
    out_dir.mkdir(parents=True, exist_ok=True)
    quarantine.to_parquet(out_dir / "quarantine.parquet", index=False)
    if real:
        config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        report.to_csv(config.OUTPUT_DIR / "door_report.csv", index=False, lineterminator="\n")
    print(f"  door: {int(report['records'].sum()):,} records checked, {len(quarantine):,} quarantined "
          f"in {time.perf_counter() - started:.1f} s")
    return {"report": report, "quarantine": quarantine, "results": results}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run the MarketSim M2 batch pipeline.")
    parser.add_argument("--stage", choices=STAGES, help="run only this stage (default: every stage built so far)")
    parser.add_argument("--raw-dir", type=Path, default=config.RAW_DIR, help="the raw zone to read (default: M1/data/raw)")
    args = parser.parse_args(argv)
    try:
        for stage in [args.stage] if args.stage else STAGES:
            print(f"stage {stage}:")
            globals()[f"stage_{stage}"](args.raw_dir)
    except readers.DoorHalt as halt:
        print(f"STOPPED by a contract: {halt}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
