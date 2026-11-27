"""T5: the runs, the events and the symbol history, flattened in DuckDB (brief, task 3).

The flattening itself is SQL, one file per source, next to this module:

    runs.sql            sim_runs.json      -> one row per (run_id, config_version)     -> dim_run (T8)
    events.sql          events.json        -> one row per corporate event              -> fact_event (T9)
    symbol_history.sql  symbol_history.csv -> one row per change to a company's record -> symbol_history (T8)

This module runs them on a raw folder, turns a rule the SQL refuses (DuckDB's error()) into a
contract halt, gives every column the type M1's pandas tables use, leaves out any event the door
quarantined (events.json is a record file, T3), and compares the result with M1's tables.
"""
import json
from pathlib import Path

import duckdb
import pandas as pd

from marketsim_m2 import config, readers
from marketsim_m2.contracts import ContractHalt

SQL_DIR = Path(__file__).parent
SOURCES = {  # table name: (SQL file, the raw file it reads)
    "sim_runs": ("runs.sql", "sim_runs.json"),
    "events": ("events.sql", "events.json"),
    "symbol_history": ("symbol_history.sql", "symbol_history.csv"),
}
NULLABLE_INTEGERS = {"halt_minutes"}  # empty on every event that is not a halt


class FlattenHalt(ContractHalt):
    """A raw file broke one of M1's rules while being flattened: the pipeline stops."""


def connect() -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB whose time zone is UTC, so every TIMESTAMPTZ comes back as UTC."""
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    return connection


def sql_text(sql_file: str, raw_dir: Path) -> str:
    """The SQL of one file, with {raw_dir} replaced by the raw folder (as a quoted SQL string's content)."""
    folder = Path(raw_dir).as_posix().replace("'", "''")
    return (SQL_DIR / sql_file).read_text(encoding="utf-8").replace("{raw_dir}", folder)


def like_m1(frame: pd.DataFrame) -> pd.DataFrame:
    """DuckDB's column types made M1's: text as pandas 'string', times in nanoseconds, nullable integers as Int64."""
    out = frame.copy()
    for column in out.columns:
        dtype = out[column].dtype
        if isinstance(dtype, pd.DatetimeTZDtype):
            out[column] = out[column].astype("datetime64[ns, UTC]")
        elif pd.api.types.is_datetime64_dtype(dtype):
            out[column] = out[column].astype("datetime64[ns]")
        elif column in NULLABLE_INTEGERS:
            out[column] = out[column].astype("Int64")
        elif dtype == object:
            out[column] = out[column].astype("string")
    return out


def flatten_table(table: str, raw_dir: Path, connection=None, door_result=None) -> pd.DataFrame:
    """One source file flattened by its SQL; a rule the SQL refuses becomes a FlattenHalt naming the file."""
    sql_file, raw_file = SOURCES[table]
    connection = connection or connect()
    if table == "events":
        records = readers.event_records(Path(raw_dir) / raw_file, door_result)
        connection.register("event_records", pd.DataFrame(
            [(position, json.dumps(event)) for position, event in records], columns=["source_index", "raw_payload"]
        ).astype({"source_index": "int64", "raw_payload": "string"}))
    try:
        return like_m1(connection.sql(sql_text(sql_file, raw_dir)).df())
    except duckdb.Error as error:
        message = str(error).split("\n")[0].removeprefix("Invalid Input Error: ")
        raise FlattenHalt(f"{raw_file} could not be flattened ({sql_file}): {message}") from error


def flatten(raw_dir: Path = config.RAW_DIR, door_results: list | None = None) -> dict:
    """The three tables, by name. Events the door quarantined are left out (by their source_index)."""
    connection = connect()
    door = {result.source_file: result for result in door_results or []}
    return {table: flatten_table(table, raw_dir, connection, door.get(raw_file))
            for table, (_, raw_file) in SOURCES.items()}


def m1_tables(raw_dir: Path = config.RAW_DIR) -> dict:
    """The same three tables as M1's pandas code flattens them (M1 T4, T5, T6)."""
    from marketsim import cleaning as c

    raw_dir = Path(raw_dir)
    return {
        "sim_runs": c.clean_sim_runs(c.read_sim_runs(raw_dir / "sim_runs.json")),
        "events": c.clean_events(c.read_events(raw_dir / "events.json")),
        "symbol_history": c.clean_symbol_history(c.read_symbol_history(raw_dir / "symbol_history.csv")),
    }


def compare_with_m1(tables: dict, raw_dir: Path = config.RAW_DIR) -> pd.DataFrame:
    """Does each DuckDB table equal M1's pandas table: same columns in the same order, same types, same values?"""
    rows = []
    for table, theirs in m1_tables(raw_dir).items():
        ours = tables[table]
        try:
            pd.testing.assert_frame_equal(ours.reset_index(drop=True), theirs.reset_index(drop=True), check_exact=True)
            rows.append({"table": table, "rows": len(ours), "m1_rows": len(theirs), "columns": ours.shape[1], "equal": True})
        except AssertionError as error:
            rows.append({"table": table, "rows": len(ours), "m1_rows": len(theirs), "columns": ours.shape[1],
                         "equal": False, "difference": " ".join(str(error).split())[:300]})
    return pd.DataFrame(rows)


def write_flattened(tables: dict, folder: Path) -> None:
    """Save the three tables as Parquet (not committed: T8 and T9 load them into the warehouse)."""
    folder.mkdir(parents=True, exist_ok=True)
    for table, frame in tables.items():
        frame.to_parquet(folder / f"{table}.parquet", index=False)
