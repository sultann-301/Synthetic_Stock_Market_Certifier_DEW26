"""T4: deliberately broken copies of the pack, to show the pipeline failing (brief, task 1).

    docker compose exec workbench python -m marketsim_m2.broken_pack              build both copies
    docker compose exec workbench python -m marketsim_m2.broken_pack --evidence   build them, run the
                                                                                  pipeline on each, and save
                                                                                  the output as evidence

The real raw zone is never touched (decision M2-T4-8): each copy is written into M2/data/ (not
committed), from the real files, with known problems planted at known rows.

- data/broken_pack_structure: bars_1m.parquet without its close column. The door stops the run:
  the file is broken as a whole.
- data/broken_pack: one problem for each layer of the contracts. A vendor row with an empty volume
  (the door quarantines it); three bars that M1's cleaning rejects, each with its reason; and one
  bar received after its run was exported, which M1 accepts and the curated contract's freshness
  rule catches, so the run stops with exit code 1.
"""
import argparse
import csv
import io
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from marketsim_m2 import config

OTHER_FILES = ["exchange_calendar.csv", "symbols.csv", "symbol_history.csv", "sim_runs.json", "events.json"]
ROWS_PACK = config.DATA_DIR / "broken_pack"
STRUCTURE_PACK = config.DATA_DIR / "broken_pack_structure"
EVIDENCE = config.DOCS_DIR / "evidence" / "failing_run.txt"
AFTER_EXPORT = pd.Timestamp("2025-07-05 12:00", tz="UTC")  # every run was exported on 2 or 3 July
VENDOR_ROW = 100  # 0-based data row of vendor_daily.csv whose volume is emptied

# Accepted bars of M1's canonical table (no quality flag, so no other copy of their minute exists),
# chosen by run, company, day and minute of session so the choice is readable and repeatable.
PLANTS = [
    ("RUN-2025A", "SEC001", "2025-03-03", 100, "low set to -1.0", "INVALID_NUMERIC_RANGE (M1's cleaning)"),
    ("RUN-2025A", "SEC001", "2025-03-03", 101, "run_id set to RUN-BROKEN", "UNKNOWN_RUN (M1's cleaning)"),
    ("RUN-2025A", "SEC001", "2025-03-03", 102, "high and low swapped", "INVALID_OHLC (M1's cleaning)"),
    ("RUN-2025C", "SEC002", "2025-03-04", 200, f"received_at set to {AFTER_EXPORT:%Y-%m-%d %H:%M} UTC",
     "accepted by M1, then the run stops: freshness (curated contract)"),
]


def planted_rows() -> pd.DataFrame:
    """The source rows of the planted bars, looked up in M1's committed canonical bars."""
    found = []
    for run, security, day, minute, change, outcome in PLANTS:
        bars = pd.read_parquet(config.M1_OUTPUT_DIR / "canonical_bars" / f"{run}.parquet",
                               columns=["source_row", "security_id", "trading_date", "minute_of_session", "quality_flags"],
                               filters=[("security_id", "==", security)])
        match = bars[(bars["trading_date"] == pd.Timestamp(day)) & (bars["minute_of_session"] == minute)]
        assert len(match) == 1 and match["quality_flags"].iloc[0] == "", f"no single clean bar for {run} {security} {day} {minute}"
        found.append({"source_row": int(match["source_row"].iloc[0]), "run_id": run, "security_id": security,
                      "trading_date": day, "minute_of_session": minute, "change": change, "expected": outcome})
    return pd.DataFrame(found)


def _copy_others(folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for name in OTHER_FILES:
        shutil.copyfile(config.RAW_DIR / name, folder / name)


def build_structure_pack(folder: Path = STRUCTURE_PACK) -> Path:
    """Every file as delivered, except bars_1m.parquet, which has lost its close column."""
    _copy_others(folder)
    shutil.copyfile(config.RAW_DIR / "vendor_daily.csv", folder / "vendor_daily.csv")
    table = pq.read_table(config.RAW_DIR / "bars_1m.parquet")
    pq.write_table(table.drop_columns(["close"]), folder / "bars_1m.parquet", compression="zstd")
    return folder


def build_rows_pack(folder: Path = ROWS_PACK) -> pd.DataFrame:
    """Every file as delivered, with the planted problems; returns what was planted where."""
    _copy_others(folder)
    plants = planted_rows()

    lines = (config.RAW_DIR / "vendor_daily.csv").read_text(encoding="utf-8").splitlines(keepends=True)
    fields = next(csv.reader([lines[VENDOR_ROW + 1]]))
    fields[-1] = ""  # the volume
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerow(fields)
    lines[VENDOR_ROW + 1] = buffer.getvalue()
    (folder / "vendor_daily.csv").write_text("".join(lines), encoding="utf-8", newline="")

    table = pq.read_table(config.RAW_DIR / "bars_1m.parquet")
    bars = table.to_pandas()
    rows = dict(zip(plants["change"], plants["source_row"]))
    low_row, run_row, swap_row, late_row = (rows[p[4]] for p in PLANTS)
    bars.loc[low_row, "low"] = -1.0
    bars.loc[run_row, "run_id"] = "RUN-BROKEN"
    bars.loc[swap_row, ["high", "low"]] = bars.loc[swap_row, ["low", "high"]].to_numpy()
    bars.loc[late_row, "received_at"] = AFTER_EXPORT
    pq.write_table(pa.Table.from_pandas(bars, schema=table.schema, preserve_index=False),
                   folder / "bars_1m.parquet", compression="zstd")

    vendor_plant = {"source_row": VENDOR_ROW, "run_id": fields[0], "security_id": "", "trading_date": fields[1],
                    "minute_of_session": None, "change": f"vendor_daily.csv: {fields[2]}'s volume emptied",
                    "expected": "MISSING_REQUIRED_FIELD (quarantined at the door)"}
    planted = pd.concat([pd.DataFrame([vendor_plant]), plants], ignore_index=True)
    planted.to_csv(folder / "planted.csv", index=False, lineterminator="\n")
    return planted


def expected_stops(planted: pd.DataFrame) -> dict:
    """What each demonstration must print to count as shown: the contract that stops it, in its own words."""
    late = planted[planted["expected"].str.contains("freshness")].iloc[0]
    return {
        STRUCTURE_PACK: ["STOPPED by a contract: bars_1m.parquet", "('close', 'double')"],
        ROWS_PACK: ["STOPPED by a contract: curated bars broke its contract", "freshness",
                    f"{late['run_id']}", f"source_row {int(late['source_row'])}"],
    }


def problems(code: int, printed: str, needed: list) -> list:
    """Why a demonstration did not fail as intended: [] when it exited 1 with every expected message."""
    found = [] if code == 1 else [f"exit code {code}, not 1"]
    return found + [f"missing: {text}" for text in needed if text not in printed]


def run_pipeline(folder: Path) -> tuple:
    """The pipeline on one raw folder, as a separate process: (exit code, everything it printed)."""
    command = [sys.executable, "-m", "marketsim_m2.pipeline", "--raw-dir", str(folder.relative_to(config.M2_DIR))]
    done = subprocess.run(command, cwd=config.M2_DIR, capture_output=True, text=True)
    printed = "\n".join(line for line in (done.stdout + done.stderr).splitlines() if not line.startswith("exchange:"))
    return done.returncode, "$ python -m marketsim_m2.pipeline --raw-dir " + command[-1] + "\n" + printed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Build deliberately broken copies of the pack.")
    parser.add_argument("--evidence", action="store_true", help="also run the pipeline on both and save its output")
    args = parser.parse_args(argv)
    build_structure_pack()
    planted = build_rows_pack()
    print(f"built {STRUCTURE_PACK.relative_to(config.M2_DIR)} and {ROWS_PACK.relative_to(config.M2_DIR)}; planted:")
    print(planted[["source_row", "change", "expected"]].to_string(index=False))
    if not args.evidence:
        return 0
    sections = ["Evidence for T4: the pipeline on two deliberately broken copies of the pack.",
                "Both copies are built from the real files by `python -m marketsim_m2.broken_pack`.", "",
                "Planted in data/broken_pack (source_row is the record's 0-based position in its file):",
                planted[["source_row", "change", "expected"]].to_string(index=False)]
    needed = expected_stops(planted)
    failed = []
    for title, folder in [("1. A file broken as a whole: bars_1m.parquet without its close column", STRUCTURE_PACK),
                          ("2. One problem for each layer of the contracts", ROWS_PACK)]:
        code, printed = run_pipeline(folder)
        wrong = problems(code, printed, needed[folder])
        verdict = "failed as intended" if not wrong else "NOT as intended: " + "; ".join(wrong)
        sections += ["", "=" * 100, title, "=" * 100, printed, f"exit code {code}: {verdict}"]
        print(f"{folder.name}: exit code {code}: {verdict}")
        failed += [f"{folder.name}: {reason}" for reason in wrong]
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text("\n".join(sections) + "\n", encoding="utf-8", newline="\n")
    print(f"saved {EVIDENCE.relative_to(config.M2_DIR)}")
    if failed:  # the evidence is saved either way, but a demonstration that did not fail as intended fails here
        print("the broken inputs were not stopped as intended: " + "; ".join(failed), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
