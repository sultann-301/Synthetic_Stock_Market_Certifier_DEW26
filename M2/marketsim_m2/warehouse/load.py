"""T8 and T9: the catalogue, the dimensions and the facts, loaded into the warehouse so that loading
twice gives exactly the same database.

Dimensions (T8) are upserted with stage-then-merge:

    1. COPY the rows into a temporary staging table shaped like the target;
    2. INSERT ... SELECT from it ON CONFLICT (key) DO UPDATE ... WHERE the row really differs.

A new key is inserted, a changed row is updated in place (so the facts' links stay valid), and an
unchanged row is not touched at all, so a second load reports 0 inserted and 0 updated. A row that is
in the warehouse but no longer in the source is kept and reported, never deleted: facts may point at
it (decision M2-T8-4). Everything happens in one transaction, in the order the links require.

Facts (T9) are replaced: the batch's slice of each fact table (its rows from the batch files, never the
stream's) is deleted and written again with COPY, all five tables in one transaction (M2-T9-1, M2-T9-2).
Nothing points at a fact, so deleting one breaks no link; a fact that left the source leaves the
warehouse too. While the rows go in, the table's keys and links are set aside and added back right
after, which checks every row in bulk (PostgreSQL's advice for bulk loads; M2-T9-3).
"""
import csv
import io
import json
from contextlib import nullcontext
from datetime import date, datetime, time, timedelta
from time import perf_counter
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.csv as pcsv
import sqlalchemy as sa

from marketsim_m2 import config

SCHEMA = "dw"

# Load order and key of each table: a table is loaded after every table it points to.
DIMENSIONS = [
    ("source_file_catalog", ["source_file"]),
    ("dim_run", ["run_id"]),
    ("dim_symbol", ["security_id"]),
    ("symbol_history", ["security_id", "change_type", "effective_date"]),
    ("symbol_version", ["security_id", "valid_from"]),
    ("dim_date", ["date"]),
    ("dim_time", ["minute_of_session"]),
]


# --- the rows of each table ------------------------------------------------------------------------

def catalog_rows(catalog: pd.DataFrame) -> pd.DataFrame:
    """T6's catalogue as it is (details is JSON text, which PostgreSQL stores as jsonb)."""
    return catalog.assign(ingested_at_utc=pd.to_datetime(catalog["ingested_at_utc"], utc=True))


def dim_run_rows(runs: pd.DataFrame) -> pd.DataFrame:
    """T5's flattened runs: one row per run, every setting; source_row is the kept export's position."""
    return runs.rename(columns={"source_index": "source_row"}).assign(source_file="sim_runs.json")


def symbol_source_rows(raw_dir: Path) -> dict:
    """security_id -> the 0-based data row of symbols.csv that M1 kept.

    When a security appears twice (SEC009, M1's SYM-1), M1 kept the copy that needed no fixing: the one
    whose ticker is already upper case and trimmed. Otherwise the security's only row.
    """
    kept = {}
    with open(Path(raw_dir) / "symbols.csv", newline="", encoding="utf-8") as source:
        for position, row in enumerate(csv.DictReader(source)):
            security = row["security_id"].strip()
            clean = row["ticker"] == row["ticker"].strip().upper()
            if security not in kept or (clean and not kept[security][1]):
                kept[security] = (position, clean)
    return {security: position for security, (position, _) in kept.items()}


def dim_symbol_rows(symbols: pd.DataFrame, versions: pd.DataFrame, raw_dir: Path = config.RAW_DIR) -> pd.DataFrame:
    """One row per security with its current attributes: those of its latest version (decision M2-T8-3).

    The latest version follows the history where symbols.csv disagrees with it (VALX's sector, M1's
    HIS-2). Listing and delisting dates come from symbols.csv. The index is declared in sim_runs.json.
    """
    latest = versions.sort_values("valid_from").groupby("security_id", sort=False).tail(1).set_index("security_id")
    listed = symbols.set_index("security_id")[["listing_date", "delisting_date"]]
    rows = latest[["ticker", "company_name", "sector", "shares_outstanding", "is_index"]].join(listed, how="left")
    positions = symbol_source_rows(raw_dir)
    rows["source_file"] = np.where(rows["is_index"], "sim_runs.json", "symbols.csv")
    rows["source_row"] = pd.array([None if index else positions[security]
                                   for security, index in zip(rows.index, rows["is_index"])], dtype="Int64")
    return rows.reset_index().sort_values("security_id", ignore_index=True)


def symbol_history_rows(history: pd.DataFrame) -> pd.DataFrame:
    """T5's history, as delivered."""
    return history.assign(source_file="symbol_history.csv")


def symbol_version_rows(versions: pd.DataFrame) -> pd.DataFrame:
    """M1's dated versions of each security's record."""
    return versions[["security_id", "valid_from", "valid_to", "ticker", "company_name", "sector",
                     "shares_outstanding", "is_index"]]


def dim_date_rows(calendar: pd.DataFrame, runs: pd.DataFrame) -> pd.DataFrame:
    """One row per calendar weekday, with what the calendar says and the parts we derive (decision M2-T8-6)."""
    day = calendar["date"]
    trading = calendar["is_trading_day"].astype(bool)
    numbers = trading.cumsum().where(trading)
    return pd.DataFrame({
        "date": day,
        "is_trading_day": trading,
        "session_open_local": calendar["session_open"],
        "session_close_local": calendar["session_close"],
        "session_minutes": calendar["session_minutes"],
        "is_early_close": trading & calendar["session_minutes"].between(1, 389),
        "note": calendar["note"],
        "in_batch_window": day.between(runs["window_start"].min(), runs["window_end"].max()),
        "trading_day_number": numbers.astype("Int64"),
        "year": day.dt.year, "quarter": day.dt.quarter, "month": day.dt.month, "month_name": day.dt.month_name(),
        "iso_week": day.dt.isocalendar().week.astype("int64"), "iso_weekday": day.dt.isocalendar().day.astype("int64"),
        "day_name": day.dt.day_name(),
    })


def band_on_a_normal_day(minute: int, clock: time, session_minutes: int = 390) -> str:
    """Appendix A's intraday bands: the last 30 minutes (close) win, then the first 30 (open), then 12:00-13:29."""
    if session_minutes - minute <= 30:
        return "close"
    if minute < 30:
        return "open"
    if time(12, 0) <= clock < time(13, 30):
        return "midday"
    return "other"


def dim_time_rows(calendar: pd.DataFrame) -> pd.DataFrame:
    """One row per minute of the session, from the calendar's normal opening time and its longest session."""
    trading = calendar[calendar["is_trading_day"].astype(bool)]
    opening = trading["session_open"].mode().iloc[0]
    minutes = int(trading["session_minutes"].max())
    clocks = [(datetime(2000, 1, 1) + opening + timedelta(minutes=m)).time() for m in range(minutes)]
    return pd.DataFrame({
        "minute_of_session": range(minutes),
        "clock_time_local": clocks,
        "hour": [c.hour for c in clocks],
        "minute": [c.minute for c in clocks],
        "minutes_to_normal_close": [minutes - m for m in range(minutes)],
        "band_normal_day": [band_on_a_normal_day(m, c, minutes) for m, c in enumerate(clocks)],
    })


def dimension_frames(catalog: pd.DataFrame, flattened: dict, curated: dict, raw_dir: Path = config.RAW_DIR) -> dict:
    """Every table T8 loads, by name, in load order."""
    frames = {
        "source_file_catalog": catalog_rows(catalog),
        "dim_run": dim_run_rows(flattened["sim_runs"]),
        "dim_symbol": dim_symbol_rows(curated["symbols"], curated["symbol_versions"], raw_dir),
        "symbol_history": symbol_history_rows(flattened["symbol_history"]),
        "symbol_version": symbol_version_rows(curated["symbol_versions"]),
        "dim_date": dim_date_rows(curated["exchange_calendar"], flattened["sim_runs"]),
        "dim_time": dim_time_rows(curated["exchange_calendar"]),
    }
    return {table: frames[table] for table, _ in DIMENSIONS}


# --- Python values the database driver understands ---------------------------------------------------

def column_types(connection, table: str) -> dict:
    """Column name -> PostgreSQL data type, in the table's column order."""
    rows = connection.execute(sa.text(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position"),
        {"schema": SCHEMA, "table": table})
    return {name: data_type for name, data_type in rows}


def to_python(value, data_type: str):
    """One pandas value as the plain Python value its PostgreSQL column expects; missing values as None."""
    if value is None or (not isinstance(value, (str, bytes, dict, list)) and pd.isna(value)):
        return None
    if data_type == "date":
        return value.date() if hasattr(value, "date") else value
    if data_type == "timestamp without time zone":
        return pd.Timestamp(value).tz_localize(None).to_pydatetime() if pd.Timestamp(value).tz else pd.Timestamp(value).to_pydatetime()
    if data_type == "timestamp with time zone":
        return pd.Timestamp(value).tz_convert("UTC").to_pydatetime()
    if data_type == "time without time zone":
        if isinstance(value, (pd.Timedelta, timedelta)):
            return (datetime(2000, 1, 1) + pd.Timedelta(value)).time()
        return value
    if isinstance(value, np.generic):
        value = value.item()
    if data_type in ("bigint", "integer", "smallint") and isinstance(value, float):
        assert value.is_integer(), f"{value} is not a whole number"
        return int(value)  # a whole number pandas stored as a float, because of a missing value nearby
    return value


def python_rows(frame: pd.DataFrame, types: dict) -> list:
    columns = list(frame.columns)
    return [tuple(to_python(value, types[column]) for column, value in zip(columns, row))
            for row in frame.itertuples(index=False, name=None)]


# --- stage, then merge ---------------------------------------------------------------------------------

def upsert(connection, table: str, frame: pd.DataFrame, key: list) -> dict:
    """Stage the rows with COPY, then merge them: insert new keys, update changed rows, leave the rest alone."""
    types = column_types(connection, table)
    columns = list(frame.columns)
    unknown = set(columns) - set(types)
    assert not unknown, f"{table} has no columns {sorted(unknown)}"
    stage = f"stage_{table}"
    names = ", ".join(columns)
    # A staging table lives until the transaction ends, so a second load in the same transaction (the
    # notebook's run-twice demonstration) first drops the one the first load left behind.
    connection.execute(sa.text(f"DROP TABLE IF EXISTS {stage}"))
    connection.execute(sa.text(f"CREATE TEMP TABLE {stage} (LIKE {SCHEMA}.{table}) ON COMMIT DROP"))
    raw = connection.connection.driver_connection  # the psycopg connection under SQLAlchemy
    with raw.cursor() as cursor:
        with cursor.copy(f"COPY {stage} ({names}) FROM STDIN") as copy:
            for row in python_rows(frame, types):
                copy.write_row(row)
    others = [c for c in columns if c not in key]
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in others)
    current = ", ".join(f"{table}.{c}" for c in others)
    incoming = ", ".join(f"EXCLUDED.{c}" for c in others)
    merged = connection.execute(sa.text(
        f"INSERT INTO {SCHEMA}.{table} AS {table} ({names}) SELECT {names} FROM {stage} "
        f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {sets} "
        f"WHERE ({current}) IS DISTINCT FROM ({incoming}) "
        f"RETURNING (xmax = 0) AS inserted")).scalars().all()
    stale = connection.execute(sa.text(
        f"SELECT count(*) FROM {SCHEMA}.{table} t WHERE NOT EXISTS "
        f"(SELECT 1 FROM {stage} s WHERE {' AND '.join(f's.{k} = t.{k}' for k in key)})")).scalar()
    inserted = sum(merged)
    return {"table": table, "rows": len(frame), "inserted": inserted, "updated": len(merged) - inserted,
            "unchanged": len(frame) - len(merged), "kept_not_in_source": stale}


def load_dimensions(connectable, frames: dict) -> pd.DataFrame:
    """Upsert the catalogue and every dimension in one transaction, in link order; one report row per table."""
    keys = dict(DIMENSIONS)
    with (connectable.begin() if isinstance(connectable, sa.Engine) else nullcontext(connectable)) as connection:
        report = [upsert(connection, table, frames[table], keys[table]) for table in frames]
    return pd.DataFrame(report)


# --- proof -------------------------------------------------------------------------------------------

def checksum(connection, table: str) -> tuple:
    """(rows, a fingerprint of all of them): the same rows in any order give the same fingerprint."""
    return tuple(connection.execute(sa.text(
        f"SELECT count(*), coalesce(sum(hashtextextended(t::text, 0)), 0) FROM {SCHEMA}.{table} t")).one())


def checksums(connectable, tables) -> dict:
    with (connectable.connect() if isinstance(connectable, sa.Engine) else nullcontext(connectable)) as connection:
        return {table: checksum(connection, table) for table in tables}


def _comparable(value):
    if isinstance(value, float):
        return round(value, 12)
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    return value


def round_trip(connectable, frames: dict) -> pd.DataFrame:
    """Read every loaded table back and compare it with what was loaded, value for value."""
    keys = dict(DIMENSIONS)
    results = []
    with (connectable.connect() if isinstance(connectable, sa.Engine) else nullcontext(connectable)) as connection:
        for table, frame in frames.items():
            types = column_types(connection, table)
            columns = list(frame.columns)
            order = ", ".join(keys[table])
            back = connection.execute(sa.text(
                f"SELECT {', '.join(columns)} FROM {SCHEMA}.{table} ORDER BY {order}")).all()
            loaded = sorted(python_rows(frame, types), key=lambda row: tuple(
                row[columns.index(k)] for k in keys[table]))
            loaded = [tuple(_comparable(json.loads(v) if types[c] == "jsonb" and isinstance(v, str) else v)
                            for c, v in zip(columns, row)) for row in loaded]
            back = [tuple(_comparable(v) for v in row) for row in back]
            results.append({"table": table, "rows_loaded": len(loaded), "rows_read_back": len(back),
                            "identical": loaded == back})
    return pd.DataFrame(results)


def missing_dimension_keys(frames: dict, curated: dict) -> dict:
    """Keys the curated facts use that no dimension row holds (empty when T9's links will all hold)."""
    def days(values):  # every date as a pandas Timestamp, so sets compare like with like
        return set(pd.to_datetime(pd.Series(list(values))).dt.normalize())

    have = {
        "run_id": set(frames["dim_run"]["run_id"]),
        "security_id": set(frames["dim_symbol"]["security_id"]),
        "date": days(frames["dim_date"]["date"]),
        "minute_of_session": {int(m) for m in frames["dim_time"]["minute_of_session"]},
        "source_file": set(frames["source_file_catalog"]["source_file"]),
    }
    used = {
        "run_id": set(curated["canonical_bars"]["run_id"].unique()) | set(curated["daily_bars"]["run_id"])
                  | set(curated["vendor"]["run_id"]),
        "security_id": set(curated["canonical_bars"]["security_id"].unique()) | set(curated["vendor"]["security_id"])
                       | set(curated["events"]["security_id"].dropna()),
        "date": days(curated["canonical_bars"]["trading_date"].unique()) | days(curated["vendor"]["date"])
                | days(curated["events"]["event_date"]),
        "minute_of_session": {int(m) for m in curated["canonical_bars"]["minute_of_session"].unique()},
        "source_file": set(curated["canonical_bars"]["source_file"].unique()) | set(curated["rejects"]["source_file"]),
    }
    return {name: sorted(map(str, used[name] - have[name]))[:5] for name in have if used[name] - have[name]}


# === T9: the facts, by delete-then-insert ===========================================================

STREAM_FILE = "stream_bars.json"
BATCH_FILES = [name for name in config.RAW_FILES if name != STREAM_FILE]
_BATCH = "source_file = ANY(ARRAY[" + ", ".join(f"'{name}'" for name in BATCH_FILES) + "])"

# Each fact, its key and the batch's slice of it: the rows a batch load owns, deletes and writes again.
# The stream's rows (source_file = stream_bars.json, T13) are in no slice, so a batch load never
# touches them. The daily bars are derived from the batch's bars alone, so the whole table is the batch's.
FACTS = [
    ("fact_bar_1m", ["bar_id"], _BATCH),
    ("fact_bar_daily", ["run_id", "security_id", "trading_date"], "TRUE"),
    ("fact_vendor_daily", ["run_id", "security_id", "trading_date"], _BATCH),
    ("fact_event", ["event_id"], _BATCH),
    ("fact_rejected_record", ["source_file", "source_row"], _BATCH),
]
FACT_KEYS = {table: key for table, key, _ in FACTS}
FACT_SLICES = {table: where for table, _, where in FACTS}
EVENT_COLUMNS = ["event_id", "type", "security_id", "ticker_as_traded", "time_raw", "event_time_utc", "event_date",
                 "earnings_session", "split_ratio", "halt_minutes", "source_file", "source_row"]


# --- the rows of each fact ---------------------------------------------------------------------------

def fact_bar_daily_rows(daily: pd.DataFrame, reconciliation: pd.DataFrame) -> pd.DataFrame:
    """M1's daily bars, each with the vendor's verdict on that day, compared on the vendor's conventions
    (split-adjusted, FENM in hundreds: M1's REC-4 and REC-5). A day only the vendor has (missing_in_ours)
    has no daily bar; its vendor row is in fact_vendor_daily."""
    key = FACT_KEYS["fact_bar_daily"]
    verdict = reconciliation[key + ["status", "mismatched_fields"]].rename(
        columns={"status": "vendor_status", "mismatched_fields": "vendor_mismatched_fields"})
    rows = daily.merge(verdict, on=key, how="left", validate="one_to_one")
    assert rows["vendor_status"].notna().all(), "a daily bar has no row in the reconciliation"
    rows["vendor_mismatched_fields"] = rows["vendor_mismatched_fields"].fillna("").astype("string")
    return rows


def fact_vendor_daily_rows(vendor: pd.DataFrame) -> pd.DataFrame:
    """The vendor's rows as delivered (never filled or rescaled, M1's D-T9-2), each resolved to its security."""
    assert vendor["security_id"].notna().all(), "a vendor row names no known security"
    rows = vendor.rename(columns={"date": "trading_date"})[
        ["run_id", "security_id", "ticker_as_traded", "trading_date", "open", "high", "low", "close", "volume",
         "source_row"]]
    return rows.assign(source_file=pd.Series("vendor_daily.csv", index=rows.index, dtype="string"))


def fact_event_rows(events: pd.DataFrame, resolved: pd.DataFrame, rejects: pd.DataFrame) -> pd.DataFrame:
    """T5's DuckDB events less the rejected ones, each with the security M1 resolved its ticker to on its date."""
    rejected = set(rejects.loc[rejects["source_file"] == "events.json", "source_row"])
    accepted = events[~events["source_index"].isin(rejected)]
    security = resolved.set_index("event_id")["security_id"]
    rows = accepted.rename(columns={"source_index": "source_row"}).assign(
        security_id=accepted["event_id"].map(security).astype("string"),
        source_file=pd.Series("events.json", index=accepted.index, dtype="string"))
    assert rows["security_id"].notna().all(), "an accepted event names no known security"
    return rows[EVENT_COLUMNS].reset_index(drop=True)


def fact_frames(curated: dict, flattened: dict) -> dict:
    """Every fact T9 loads, by name: the curated tables of T4 and T5's flattened events."""
    return {
        "fact_bar_1m": curated["canonical_bars"],  # already the table's 20 columns (DD §5)
        "fact_bar_daily": fact_bar_daily_rows(curated["daily_bars"], curated["reconciliation"]),
        "fact_vendor_daily": fact_vendor_daily_rows(curated["vendor"]),
        "fact_event": fact_event_rows(flattened["events"], curated["events"], curated["rejects"]),
        "fact_rejected_record": curated["rejects"],
    }


def saved_tables(curated_dir: Path = config.DATA_DIR / "curated" / "pack",
                 flattened_dir: Path = config.DATA_DIR / "flattened" / "pack") -> tuple:
    """(curated, flattened) as the pipeline saved them for the real pack, for tests and notebooks."""
    curated = {path.stem: pd.read_parquet(path) for path in sorted(Path(curated_dir).glob("*.parquet"))}
    flattened = {path.stem: pd.read_parquet(path) for path in sorted(Path(flattened_dir).glob("*.parquet"))}
    return curated, flattened


# --- writing: COPY, with the keys and links checked in bulk afterwards ---------------------------------

COPY_ROWS = 250_000  # rows turned into CSV text at a time, so a run is never held twice in memory
LOAD_MEMORY = "512MB"  # PostgreSQL's memory to build an index (load) or join for the link checks, per transaction


def _for_postgres(part: pd.DataFrame, types: dict) -> pd.DataFrame:
    """Rows as their columns' PostgreSQL types expect them: a local time without its zone, a date without a time."""
    changes = {}
    for column in part.columns:
        values = part[column]
        if types[column] == "timestamp without time zone" and isinstance(values.dtype, pd.DatetimeTZDtype):
            changes[column] = values.dt.tz_localize(None)  # the New York wall-clock time, as in M1
        elif types[column] == "date" and pd.api.types.is_datetime64_any_dtype(values.dtype):
            changes[column] = values.dt.date
    return part.assign(**changes)


def copy_frame(connection, table: str, frame: pd.DataFrame, types: dict | None = None, into: str | None = None) -> None:
    """COPY the frame into the table (or into a table shaped like it) as CSV text, COPY_ROWS rows at a time.
    An empty value is NULL; "" is an empty text."""
    types = types or column_types(connection, table)
    names = ", ".join(frame.columns)
    raw = connection.connection.driver_connection  # the psycopg connection, inside SQLAlchemy's transaction
    with raw.cursor() as cursor, cursor.copy(f"COPY {into or SCHEMA + '.' + table} ({names}) FROM STDIN (FORMAT csv)") as copy:
        for start in range(0, len(frame), COPY_ROWS):
            text = io.BytesIO()
            part = _for_postgres(frame.iloc[start:start + COPY_ROWS], types)
            pcsv.write_csv(pa.Table.from_pandas(part, preserve_index=False), text,
                           pcsv.WriteOptions(include_header=False))
            copy.write(text.getvalue())


def keys_and_links(connection, table: str) -> list:
    """The table's primary key, unique keys and foreign keys as PostgreSQL itself defines them: (name, definition)."""
    return connection.execute(sa.text(
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid = CAST(:table AS regclass) AND contype IN ('p', 'u', 'f') "
        "ORDER BY CASE contype WHEN 'p' THEN 0 WHEN 'u' THEN 1 ELSE 2 END, conname"),
        {"table": f"{SCHEMA}.{table}"}).all()


def replace_slice(connection, table: str, frame: pd.DataFrame) -> dict:
    """Replace the batch's slice of one fact with frame; every other row (the stream's) stays as it is.

    1. The rows outside the slice are set aside in a temporary table.
    2. TRUNCATE empties the table: it starts a new, empty file instead of marking millions of rows
       deleted, so no dead rows are left for later scans, index builds and vacuums to wade through
       (DELETE was measured 2 to 3 times slower, M2-T9-3). Inside the transaction it is undone by a rollback.
    3. The keys and links are dropped, the slice is written with COPY and the set-aside rows put back.
    4. The keys and links are added back exactly as PostgreSQL defined them: each unique index is built
       once and each link checked with one query, instead of once per row. A duplicate key or a broken
       link fails here, inside the transaction, so the whole load is undone.
    """
    from marketsim_m2.warehouse import WarehouseHalt

    types = column_types(connection, table)
    unknown = set(frame.columns) - set(types)
    assert not unknown, f"{table} has no columns {sorted(unknown)}"
    where = FACT_SLICES[table]
    started = perf_counter()
    replaced = connection.exec_driver_sql(f"SELECT count(*) FROM {SCHEMA}.{table} WHERE {where}").scalar()
    connection.exec_driver_sql(f"DROP TABLE IF EXISTS kept_{table}")  # left by an earlier load in this transaction
    kept = connection.exec_driver_sql(f"CREATE TEMP TABLE kept_{table} ON COMMIT DROP AS "
                                      f"SELECT * FROM {SCHEMA}.{table} WHERE NOT ({where})").rowcount
    connection.exec_driver_sql(f"TRUNCATE {SCHEMA}.{table}")
    constraints = keys_and_links(connection, table)
    for name, _ in constraints:
        connection.exec_driver_sql(f'ALTER TABLE {SCHEMA}.{table} DROP CONSTRAINT "{name}"')
    copy_frame(connection, table, frame, types)
    connection.exec_driver_sql(f"INSERT INTO {SCHEMA}.{table} SELECT * FROM kept_{table}")
    for name, definition in constraints:
        connection.exec_driver_sql(f'ALTER TABLE {SCHEMA}.{table} ADD CONSTRAINT "{name}" {definition}')
    connection.exec_driver_sql(f"ANALYZE {SCHEMA}.{table}")  # fresh statistics for the query planner
    in_slice = connection.exec_driver_sql(f"SELECT count(*) FROM {SCHEMA}.{table} WHERE {where}").scalar()
    if in_slice != len(frame):
        raise WarehouseHalt(f"{table}: {len(frame):,} rows written, but the batch's slice holds {in_slice:,}")
    return {"table": table, "rows": len(frame), "replaced": replaced, "inserted": in_slice,
            "kept_outside_slice": kept, "seconds": round(perf_counter() - started, 1)}


def load_facts(connectable, frames: dict) -> pd.DataFrame:
    """Replace the batch's slice of all five facts in one transaction; one report row per table.

    Given an engine, the load is its own transaction: if anything fails, every table stays exactly as it
    was. Given a connection, it runs inside the caller's transaction (tests roll that back).
    """
    import psycopg

    from marketsim_m2.warehouse import WarehouseHalt

    if isinstance(connectable, sa.Engine):
        try:
            with connectable.begin() as connection:
                return load_facts(connection, frames)
        except WarehouseHalt as halt:
            raise WarehouseHalt(f"{halt}; the load was undone, every table is as it was") from halt
    try:
        # Memory for building the unique indexes, for this transaction only (the default, 64 MB, sorts on disk).
        connectable.exec_driver_sql(f"SET LOCAL maintenance_work_mem = '{LOAD_MEMORY}'")
        return pd.DataFrame([replace_slice(connectable, table, frames[table]) for table, _, _ in FACTS])
    except (sa.exc.DBAPIError, psycopg.Error) as error:
        detail = getattr(error, "orig", None) or error
        raise WarehouseHalt(f"PostgreSQL refused the facts: {' '.join(str(detail).split())}") from error


# --- reading back: zone 3 -----------------------------------------------------------------------------

def _arrow_type(dtype) -> pa.DataType:
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return pa.timestamp("ns")
    if pd.api.types.is_bool_dtype(dtype):
        return pa.bool_()
    if pd.api.types.is_integer_dtype(dtype):
        return pa.int64()
    if pd.api.types.is_float_dtype(dtype):
        return pa.float64()
    return pa.string()


def _as_loaded(values: pd.Series, dtype, data_type: str) -> pd.Series:
    """A column read back from PostgreSQL, in the pandas dtype of the frame that was loaded."""
    if isinstance(dtype, pd.DatetimeTZDtype):  # an instant is read in UTC, a local time as New York wall clock
        zone = "UTC" if data_type == "timestamp with time zone" else dtype.tz
        return values.dt.tz_localize(zone).dt.tz_convert(dtype.tz).astype(dtype)
    return values.astype(dtype)


def _literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def read_back(connection, table: str, like: pd.DataFrame, run_id: str | None = None) -> pd.DataFrame:
    """The batch's slice of a fact (one run's, when run_id is given), in the columns and dtypes of `like`,
    sorted by its key in pandas. Read with COPY, parsed by pyarrow."""
    types = column_types(connection, table)
    columns = list(like.columns)
    where = FACT_SLICES[table] + (f" AND run_id = {_literal(run_id)}" if run_id is not None else "")
    select = ", ".join(f"({c} AT TIME ZONE 'UTC') AS {c}" if types[c] == "timestamp with time zone" else c
                       for c in columns)
    query = f"SELECT {select} FROM {SCHEMA}.{table} WHERE {where}"
    text = io.BytesIO()
    raw = connection.connection.driver_connection
    with raw.cursor() as cursor, cursor.copy(f"COPY ({query}) TO STDOUT (FORMAT csv)") as copy:
        for chunk in copy:
            text.write(chunk)
    if not text.tell():
        return like.iloc[0:0].reset_index(drop=True)
    text.seek(0)
    arrow = pcsv.read_csv(text, read_options=pcsv.ReadOptions(column_names=columns), convert_options=pcsv.ConvertOptions(
        column_types={c: _arrow_type(like[c].dtype) for c in columns},
        strings_can_be_null=True, quoted_strings_can_be_null=False, true_values=["t"], false_values=["f"]))
    del text
    back = arrow.to_pandas(types_mapper={pa.string(): pd.StringDtype()}.get)  # text straight to pandas strings
    back = pd.DataFrame({c: _as_loaded(back[c], like[c].dtype, types[c]) for c in columns})
    return back.sort_values(FACT_KEYS[table], ignore_index=True)


def difference(loaded: pd.DataFrame, back: pd.DataFrame, key: list) -> str:
    """'' when back holds exactly the loaded rows, values and dtypes; otherwise what differs first."""
    expected = loaded.sort_values(key, ignore_index=True)
    try:
        pd.testing.assert_frame_equal(expected, back, check_exact=True)
    except AssertionError as error:
        return " ".join(str(error).split())[:300]
    return ""


def zone_three(table: str, back: pd.DataFrame, curated: dict, rows: int) -> str:
    """T4's contracts again, on a fact read back from PostgreSQL (decision M2-T4-3). Halts on a failure."""
    from marketsim_m2.contracts import schemas as zs

    if table == "fact_bar_1m":
        schema = zs.curated_bars_schema(curated["sim_runs"], curated["symbol_versions"],
                                        curated["exchange_calendar"], expected_rows=rows)
        zs.check_zone("warehouse bars", back, schema)
    elif table == "fact_bar_daily":
        daily = list(zs.daily_bars_schema().columns)
        zs.check_zone("warehouse daily bars", back[daily], zs.daily_bars_schema())
        verdicts = back[FACT_KEYS[table] + ["vendor_status"]].rename(columns={"vendor_status": "status"})
        zs.check_zone("warehouse vendor verdicts", verdicts, zs.reconciliation_schema())
    elif table == "fact_rejected_record":
        zs.check_zone("warehouse rejects", back, zs.rejects_schema())
    else:
        return "no T4 schema: the database's keys, links and checks"
    return "passed"


def broken_links(connection, table: str) -> tuple:
    """(links checked, rows whose linked value has no row in the table it points to): 0 when every link holds."""
    links = connection.execute(sa.text("""
        SELECT a.attname, c.confrelid::regclass::text, b.attname
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
        JOIN pg_attribute b ON b.attrelid = c.confrelid AND b.attnum = c.confkey[1]
        WHERE c.conrelid = CAST(:table AS regclass) AND c.contype = 'f'
        ORDER BY a.attname"""), {"table": f"{SCHEMA}.{table}"}).all()
    broken = sum(connection.exec_driver_sql(
        f"SELECT count(*) FROM {SCHEMA}.{table} f WHERE f.{column} IS NOT NULL AND NOT EXISTS "
        f"(SELECT 1 FROM {target} d WHERE d.{target_column} = f.{column})").scalar()
        for column, target, target_column in links)
    return len(links), broken


def rows_without_source(connection, table: str):
    """Rows missing their source_file or source_row; None for a table derived from other facts."""
    if not {"source_file", "source_row"} <= set(column_types(connection, table)):
        return None
    return connection.exec_driver_sql(
        f"SELECT count(*) FROM {SCHEMA}.{table} WHERE source_file IS NULL OR source_row IS NULL").scalar()


def check_facts(connectable, frames: dict, curated: dict) -> pd.DataFrame:
    """Zone 3: every fact read back from PostgreSQL equals what was loaded and passes T4's contracts again;
    every link holds and every row names its source. The bars are read and checked one run at a time."""
    results = []
    with (connectable.begin() if isinstance(connectable, sa.Engine) else nullcontext(connectable)) as connection:
        connection.exec_driver_sql(f"SET LOCAL work_mem = '{LOAD_MEMORY}'")  # the link checks join in memory
        for table, key, _ in FACTS:
            loaded = frames[table]
            runs = sorted(loaded["run_id"].unique()) if table == "fact_bar_1m" else [None]
            read, differences, zone = 0, [], ""
            for run in runs:
                part = loaded if run is None else loaded[loaded["run_id"] == run]
                back = read_back(connection, table, part, run)
                read += len(back)
                found = difference(part, back, key)
                if found:
                    differences.append(f"{run or table}: {found}")
                zone = zone_three(table, back, curated, len(part))
                del back, part
            links, broken = broken_links(connection, table)
            results.append({"table": table, "rows_loaded": len(loaded), "rows_read_back": read,
                            "identical": not differences, "zone_3": zone, "links_checked": links,
                            "broken_links": broken, "rows_without_source": rows_without_source(connection, table),
                            "difference": "; ".join(differences)})
    return pd.DataFrame(results).astype({"rows_without_source": "Int64"})


def warehouse_tables(connectable) -> list:
    """Every table of the dw schema, by name."""
    with connectable.connect() as connection:
        return list(connection.execute(sa.text(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relkind = 'r' ORDER BY c.relname"), {"schema": SCHEMA}).scalars())


def snapshot(connectable) -> dict:
    """(rows, checksum) of every warehouse table: what the run-twice test compares."""
    return checksums(connectable, warehouse_tables(connectable))
