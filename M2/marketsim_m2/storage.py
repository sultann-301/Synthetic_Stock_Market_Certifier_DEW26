"""T11: the curated bars as partitioned Parquet, benchmarked against CSV, and queried from DuckDB.

The curated bars (data/curated/pack/canonical_bars.parquet, saved by the curate stage) are written in
several layouts with DuckDB's COPY ... TO (one per folder), each sorted by run, security and time, and read back with
read_parquet(..., hive_partitioning = true): a folder name such as run_id=RUN-2025B/trading_month=2025-03
becomes a column again. Every layout must hold exactly the curated rows (same count, same fingerprint).

    docker compose exec workbench python -m marketsim_m2.storage --benchmark

writes every layout and a CSV copy into data/benchmark/ (not committed), times four queries on each
(median of 5 runs after a warm-up run), and writes output/storage_benchmark.csv and
docs/evidence/storage_plans.txt. The pipeline's parquet stage writes only the chosen layout, LAKE_BARS,
which Spark reads in Phase 4 (decisions M2-T11-1 to M2-T11-8).
"""
import argparse
import shutil
import statistics
import sys
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

import duckdb
import pandas as pd

from marketsim_m2 import config

CURATED_BARS = config.DATA_DIR / "curated" / "pack" / "canonical_bars.parquet"
LAKE_BARS = config.DATA_DIR / "lake" / "canonical_bars"   # Spark: /opt/m2/data/lake/canonical_bars
BENCHMARK_DIR = config.DATA_DIR / "benchmark"
BENCHMARK_CSV = config.OUTPUT_DIR / "storage_benchmark.csv"
PLANS_TXT = config.DOCS_DIR / "evidence" / "storage_plans.txt"
DUCKDB_MEMORY = "3GB"  # sorting 4.2 million rows spills to disk past this, instead of filling Docker's memory

# The canonical bar (DD §5) as the lake stores it, with the warehouse's types (T7): a local time is the New
# York wall clock without a zone, an instant is in UTC, a trading date is a date. Microseconds throughout:
# Spark cannot read nanosecond Parquet timestamps.
COLUMNS = {
    "bar_id": "VARCHAR", "source_file": "VARCHAR", "source_row": "BIGINT", "run_id": "VARCHAR",
    "security_id": "VARCHAR", "ticker_as_traded": "VARCHAR", "bar_start_local": "TIMESTAMP",
    "bar_start_utc": "TIMESTAMPTZ", "trading_date": "DATE", "minute_of_session": "BIGINT",
    "open": "DOUBLE", "high": "DOUBLE", "low": "DOUBLE", "close": "DOUBLE", "volume": "BIGINT",
    "adj_factor": "DOUBLE", "adj_close": "DOUBLE", "received_at_utc": "TIMESTAMPTZ", "lateness_s": "DOUBLE",
    "quality_flags": "VARCHAR",
}
# Inside every file a security's bars sit together, in time order, so each row group covers a narrow range of
# securities and a query for one can skip the others (row-group pruning).
SORT = "run_id, security_id, bar_start_utc"
ROWS = 4_240_455


@dataclass(frozen=True)
class Layout:
    name: str
    format: str                     # 'parquet' or 'csv'
    partition_by: tuple = ()        # folder levels, outermost first
    compression: str | None = None  # Parquet codec

    @property
    def label(self) -> str:
        if self.format == "csv":
            return "CSV, one file"
        where = "by " + " and ".join(self.partition_by) if self.partition_by else "one file"
        return f"Parquet {where}, {self.compression}"


LAYOUTS = [
    Layout("csv", "csv"),
    Layout("parquet_one_file_snappy", "parquet", (), "snappy"),
    Layout("parquet_one_file_zstd", "parquet", (), "zstd"),
    Layout("parquet_by_run", "parquet", ("run_id",), "zstd"),
    Layout("parquet_by_run_month", "parquet", ("run_id", "trading_month"), "zstd"),
    Layout("parquet_by_run_day", "parquet", ("run_id", "trading_date"), "zstd"),
]
CHOSEN = "parquet_by_run"  # from the benchmark (decision M2-T11-6)

# Where the benchmark runs. M2/data is the Windows folder shared into Docker, where Spark reads; every
# file and folder operation there crosses into Windows. The container's own disk is plain Linux.
DISKS = {"shared folder (M2/data)": BENCHMARK_DIR, "container disk (/tmp)": Path("/tmp/marketsim_benchmark")}


def layout(name: str) -> Layout:
    return next(item for item in LAYOUTS if item.name == name)


def connect() -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB in UTC, with a memory cap and a place to spill."""
    connection = duckdb.connect()
    try:  # no progress bar in scripts and logs; in Jupyter, DuckDB refuses the setting without ipywidgets
        connection.execute("SET enable_progress_bar = false")
    except duckdb.InvalidInputException:
        pass
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute(f"SET memory_limit = '{DUCKDB_MEMORY}'")
    connection.execute("SET temp_directory = '/tmp/duckdb_spill'" if Path("/tmp").exists() else "SELECT 1")
    return connection


def _quoted(path: Path) -> str:
    return "'" + Path(path).as_posix().replace("'", "''") + "'"


def lake_select(source: Path = CURATED_BARS, extra: tuple = ()) -> str:
    """The curated bars in the lake's columns and types, plus any partition column that is not one of them."""
    columns = {
        "bar_start_local": "timezone('America/New_York', bar_start_local) AS bar_start_local",  # wall clock
        "trading_date": "CAST(trading_date AS DATE) AS trading_date",
        "received_at_utc": "CAST(received_at_utc AS TIMESTAMPTZ) AS received_at_utc",
    }
    select = [columns.get(name, f"CAST({name} AS {kind}) AS {name}") for name, kind in COLUMNS.items()]
    if "trading_month" in extra:
        select.append("strftime(CAST(trading_date AS DATE), '%Y-%m') AS trading_month")
    return f"SELECT {', '.join(select)} FROM read_parquet({_quoted(source)}) ORDER BY {SORT}"


def target(item: Layout, root: Path) -> Path:
    """Where a layout is written: a file for one-file layouts, a folder for partitioned ones."""
    if item.format == "csv":
        return root / item.name / "canonical_bars.csv"
    if not item.partition_by:
        return root / item.name / "canonical_bars.parquet"
    return root / item.name


def write(item: Layout, root: Path, source: Path = CURATED_BARS, connection=None) -> Path:
    """Write the layout afresh (anything already there is removed first); returns where it is.

    A partitioned layout is written one folder at a time, each with its own COPY, in Hive's naming
    (run_id=RUN-2025B/trading_month=2025-03/data_0.parquet), the folder's key left out of its file. DuckDB's
    own PARTITION_BY was tried first and measured: it did not keep the ORDER BY inside the files (even with
    one thread) and, past 100 open files, started new ones (1,098 files for 369 folders). One COPY per
    folder keeps every file sorted, one file per folder, and the same files on every rerun.
    """
    connection = connection or connect()
    where = target(item, root)
    shutil.rmtree(root / item.name, ignore_errors=True)
    (root / item.name).mkdir(parents=True, exist_ok=True)
    if item.format == "csv":
        # CSV writes '' and a missing value alike, as nothing; quoting the text column keeps '' apart.
        connection.execute(f"COPY ({lake_select(source)}) TO {_quoted(where)} "
                           f"(FORMAT csv, HEADER true, FORCE_QUOTE (quality_flags))")
        return where
    options = f"FORMAT parquet, COMPRESSION {item.compression}"
    if not item.partition_by:
        connection.execute(f"COPY ({lake_select(source)}) TO {_quoted(where)} ({options})")
        return where
    keys = list(item.partition_by)
    connection.execute(f"CREATE OR REPLACE TEMP TABLE lake_rows AS {lake_select(source, item.partition_by)}")
    try:
        inside = [name for name in COLUMNS if name not in keys]
        for values in connection.execute(f"SELECT DISTINCT {', '.join(keys)} FROM lake_rows ORDER BY ALL").fetchall():
            folder = where.joinpath(*(f"{key}={value}" for key, value in zip(keys, values)))
            folder.mkdir(parents=True)
            match = " AND ".join(f"{key} = {_literal(value)}" for key, value in zip(keys, values))
            connection.execute(f"COPY (SELECT {', '.join(inside)} FROM lake_rows WHERE {match} ORDER BY {SORT}) "
                               f"TO {_quoted(folder / 'data_0.parquet')} ({options})")
    finally:
        connection.execute("DROP TABLE IF EXISTS lake_rows")
    return where


def _literal(value) -> str:
    """A partition value as a SQL literal: dates as dates, everything else as text."""
    if hasattr(value, "isoformat"):
        return f"DATE '{value.isoformat()}'"
    return "'" + str(value).replace("'", "''") + "'"


def scan(item: Layout, root: Path) -> str:
    """The SQL that reads a layout as one table, folder names included as columns."""
    where = target(item, root)
    if item.format == "csv":
        columns = "{" + ", ".join(f"'{name}': '{kind}'" for name, kind in COLUMNS.items()) + "}"
        # allow_quoted_nulls = false: a quoted empty value ("") is an empty text, not a missing one
        return f"read_csv({_quoted(where)}, header = true, columns = {columns}, allow_quoted_nulls = false)"
    if item.partition_by:
        return f"read_parquet({_quoted(where / '**' / '*.parquet')}, hive_partitioning = true)"
    return f"read_parquet({_quoted(where)})"


def fingerprint(connection, source_sql: str) -> tuple:
    """(rows, a sum of every row's hash over the canonical columns): the same rows in any order give the same."""
    columns = ", ".join(COLUMNS)
    rows, total = connection.execute(f"SELECT count(*), sum(hash({columns})) FROM {source_sql}").fetchone()
    return int(rows), int(total)


def files(item: Layout, root: Path) -> list:
    folder = root / item.name
    return sorted(path for path in folder.rglob("*") if path.is_file())


# --- the benchmark ------------------------------------------------------------------------------------

# Each query is written as a user of the layout would write it: where the folders hold trading_month, the
# March query also names the month, so the folders can be skipped.
QUERIES = {
    "q1_one_run": ("One run's daily OHLCV",
                   "SELECT security_id, trading_date, arg_min(open, bar_start_utc) AS open, max(high) AS high, "
                   "min(low) AS low, arg_max(close, bar_start_utc) AS close, sum(volume) AS volume "
                   "FROM {source} WHERE run_id = 'RUN-2025B' GROUP BY ALL ORDER BY ALL"),
    "q2_one_month": ("Every bar of March, all runs",
                     "SELECT run_id, security_id, count(*) AS bars, sum(volume) AS volume FROM {source} "
                     "WHERE trading_date BETWEEN DATE '2025-03-01' AND DATE '2025-03-31'{month} "
                     "GROUP BY ALL ORDER BY ALL"),
    "q3_one_ticker": ("One company (DALN, SEC004) across all runs",
                      "SELECT run_id, trading_date, count(*) AS bars, min(low) AS low, max(high) AS high "
                      "FROM {source} WHERE security_id = 'SEC004' GROUP BY ALL ORDER BY ALL"),
    "q4_full_scan": ("Total volume per run and company, every bar",
                     "SELECT run_id, security_id, count(*) AS bars, sum(volume) AS volume FROM {source} "
                     "GROUP BY ALL ORDER BY ALL"),
}
RUNS, WARM_UP = 5, 1


def query_sql(query: str, item: Layout, root: Path) -> str:
    month = " AND trading_month = '2025-03'" if "trading_month" in item.partition_by else ""
    return QUERIES[query][1].format(source=scan(item, root), month=month)


def timed(connection, sql: str) -> tuple:
    """(median seconds of RUNS runs after WARM_UP, the result rows)."""
    for _ in range(WARM_UP):
        result = connection.execute(sql).fetchall()
    seconds = []
    for _ in range(RUNS):
        started = perf_counter()
        result = connection.execute(sql).fetchall()
        seconds.append(perf_counter() - started)
    return statistics.median(seconds), result


def plan(connection, sql: str) -> str:
    """DuckDB's EXPLAIN ANALYZE: the plan as run, with what each step really read."""
    return "\n".join(row[1] for row in connection.execute("EXPLAIN ANALYZE " + sql).fetchall())


def files_read(plan_text: str) -> int | None:
    """'Total Files Read' from an EXPLAIN ANALYZE text, when DuckDB reports it."""
    for line in plan_text.splitlines():
        if "Total Files Read" in line:
            return int("".join(ch for ch in line.split(":")[-1] if ch.isdigit()))
    return None


def benchmark(root: Path = BENCHMARK_DIR, source: Path = CURATED_BARS) -> tuple:
    """Write every layout, check it holds the curated rows, time the queries; (table, plans text)."""
    connection = connect()
    expected = fingerprint(connection, f"({lake_select(source)})")
    rows, plans, answers = [], [], {}
    for item in LAYOUTS:
        started = perf_counter()
        write(item, root, source, connection)
        written = perf_counter() - started
        stored = files(item, root)
        held = fingerprint(connection, scan(item, root))
        row = {"layout": item.name, "description": item.label, "folders": len({p.parent for p in stored}),
               "files": len(stored), "size_mb": round(sum(p.stat().st_size for p in stored) / 1e6, 1),
               "rows": held[0], "same_rows_as_curated": held == expected, "write_s": round(written, 1)}
        for query in QUERIES:
            sql = query_sql(query, item, root)
            seconds, result = timed(connection, sql)
            row[f"{query}_s"] = round(seconds, 3)
            answers.setdefault(query, {})[item.name] = result
            if query == "q1_one_run" and item.format == "parquet":
                text = plan(connection, sql)
                row["q1_files_read"] = files_read(text)
                plans.append(f"=== {item.label}: {QUERIES[query][0]} ===\n{text}\n")
        print(f"  {item.label:<45} {row['files']:>4} files {row['size_mb']:>8.1f} MB  "
              + "  ".join(f"{q[:2]} {row[f'{q}_s']:.3f} s" for q in QUERIES), flush=True)
        rows.append(row)
    for query, by_layout in answers.items():  # every layout must give the very same answer
        first = next(iter(by_layout.values()))
        assert all(result == first for result in by_layout.values()), f"{query}: the layouts disagree"
    table = pd.DataFrame(rows)
    table["q1_files_read"] = table["q1_files_read"].astype("Int64")
    return table, "\n".join(plans)


def write_lake(source: Path = CURATED_BARS, destination: Path = LAKE_BARS) -> dict:
    """The pipeline's copy for Spark: the chosen layout, checked against the curated rows.

    FILES-1: the new lake is written beside the current one (`canonical_bars.new`), checked there, and only
    then swapped into place, so an interrupted or wrong write leaves the previous lake as it was.
    """
    item = layout(CHOSEN)
    connection = connect()
    started = perf_counter()
    root = destination.parent
    staged = Layout(destination.name + ".new", item.format, item.partition_by, item.compression)
    write(staged, root, source, connection)
    expected = fingerprint(connection, f"({lake_select(source)})")
    held = fingerprint(connection, scan(staged, root))
    stored = files(staged, root)
    connection.close()
    result = {"layout": item.name, "path": destination, "files": len(stored),
              "size_mb": round(sum(p.stat().st_size for p in stored) / 1e6, 1), "rows": held[0],
              "same_rows_as_curated": held == expected}
    new, old = root / staged.name, root / (destination.name + ".old")
    if held != expected:  # keep the current lake; the caller stops the pipeline
        shutil.rmtree(new, ignore_errors=True)
    else:
        shutil.rmtree(old, ignore_errors=True)
        if destination.exists():
            destination.rename(old)
        new.rename(destination)
        shutil.rmtree(old, ignore_errors=True)
    result["seconds"] = round(perf_counter() - started, 1)
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="T11: the bars as partitioned Parquet, and the benchmark.")
    parser.add_argument("--benchmark", action="store_true", help="write every layout and time the queries")
    args = parser.parse_args(argv)
    if not CURATED_BARS.exists():
        print("run the pipeline first: it saves the curated bars this reads", file=sys.stderr)
        return 1
    if not args.benchmark:
        print(write_lake())
        return 0
    tables, plans = [], ""
    for disk, root in DISKS.items():
        print(f"on the {disk} ({root.as_posix()}):", flush=True)
        table, text = benchmark(root)
        tables.append(table.assign(disk=disk))
        plans = plans or text  # the plans of the first disk, where Spark reads
        if root != BENCHMARK_DIR:
            shutil.rmtree(root, ignore_errors=True)  # the container's own disk: free the space again
    table = pd.concat(tables, ignore_index=True)
    table = table[["disk"] + [column for column in table.columns if column != "disk"]]
    config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    table.to_csv(BENCHMARK_CSV, index=False, lineterminator="\n")
    PLANS_TXT.parent.mkdir(parents=True, exist_ok=True)
    PLANS_TXT.write_text(plans, encoding="utf-8", newline="\n")
    print(table.to_string(index=False))
    print(f"written {BENCHMARK_CSV.relative_to(config.M2_DIR).as_posix()} and "
          f"{PLANS_TXT.relative_to(config.M2_DIR).as_posix()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
