"""T8: the source-file catalogue and the dimensions, upserted into the warehouse.

Each table is built as a DataFrame from what earlier stages produced (T6's catalogue, T5's flattened
runs and history, M1's cleaned symbols, versions and calendar), then written with stage-then-merge:

    1. COPY the rows into a temporary staging table shaped like the target;
    2. INSERT ... SELECT from it ON CONFLICT (key) DO UPDATE ... WHERE the row really differs.

A new key is inserted, a changed row is updated in place (so the facts' links stay valid), and an
unchanged row is not touched at all, so a second load reports 0 inserted and 0 updated. A row that is
in the warehouse but no longer in the source is kept and reported, never deleted: facts may point at
it (decision M2-T8-4). Everything happens in one transaction, in the order the links require.
"""
import csv
import json
from datetime import date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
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


def load_dimensions(connectable: sa.Engine, frames: dict) -> pd.DataFrame:
    """Upsert the catalogue and every dimension in one transaction, in link order; one report row per table."""
    keys = dict(DIMENSIONS)
    with connectable.begin() as connection:
        report = [upsert(connection, table, frames[table], keys[table]) for table in frames]
    return pd.DataFrame(report)


# --- proof -------------------------------------------------------------------------------------------

def checksum(connection, table: str) -> tuple:
    """(rows, a fingerprint of all of them): the same rows in any order give the same fingerprint."""
    return tuple(connection.execute(sa.text(
        f"SELECT count(*), coalesce(sum(hashtextextended(t::text, 0)), 0) FROM {SCHEMA}.{table} t")).one())


def checksums(connectable: sa.Engine, tables) -> dict:
    with connectable.connect() as connection:
        return {table: checksum(connection, table) for table in tables}


def _comparable(value):
    if isinstance(value, float):
        return round(value, 12)
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    return value


def round_trip(connectable: sa.Engine, frames: dict) -> pd.DataFrame:
    """Read every loaded table back and compare it with what was loaded, value for value."""
    keys = dict(DIMENSIONS)
    results = []
    with connectable.connect() as connection:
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
