"""T9's two measurements, so the load's design rests on numbers (decisions M2-T9-3 and M2-T9-8):

1. load_methods: five ways to write the 4.2 million bars again, each timed in a transaction that is
   rolled back, so the warehouse is the same afterwards.
2. key_costs: what our text keys cost in fact_bar_1m (M2-T7-4), against whole numbers.

Run in the workbench after the pipeline has loaded the warehouse (about 6 minutes):

    docker compose exec workbench python -m marketsim_m2.warehouse.measure              both
    docker compose exec workbench python -m marketsim_m2.warehouse.measure --keys-only  the key costs alone

It writes docs/evidence/load_methods.csv and docs/evidence/key_costs.csv; notebook 02 shows them.
The upserts are timed on an unchanged warehouse, their best case: every row conflicts and nothing is
written. The replacing methods rewrite every row.
"""
import sys
from time import perf_counter

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config, warehouse
from marketsim_m2.warehouse import load

EVIDENCE = config.DOCS_DIR / "evidence"
BARS = "fact_bar_1m"
TABLE = f"{load.SCHEMA}.{BARS}"
SAMPLE = 10_000  # rows for the one-statement-per-row method; it is scaled up to the whole table
MEASURED_RUN = "RUN-2025A"


def _upsert_sql(source: str, columns: list) -> str:
    others = [c for c in columns if c != "bar_id"]
    return (f"INSERT INTO {TABLE} AS t ({', '.join(columns)}) SELECT {', '.join(columns)} FROM {source} "
            f"ON CONFLICT (bar_id) DO UPDATE SET {', '.join(f'{c} = EXCLUDED.{c}' for c in others)} "
            f"WHERE ({', '.join(f't.{c}' for c in others)}) IS DISTINCT FROM ({', '.join(f'EXCLUDED.{c}' for c in others)})")


def _timed(engine, action) -> float:
    """Seconds the action takes inside a transaction that is then rolled back."""
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            connection.exec_driver_sql(f"SET LOCAL maintenance_work_mem = '{load.LOAD_MEMORY}'")
            started = perf_counter()
            action(connection)
            return perf_counter() - started
        finally:
            transaction.rollback()


def load_methods(engine: sa.Engine, bars: pd.DataFrame) -> pd.DataFrame:
    """Each way of writing the bars again, timed on the warehouse as loaded, then scaled to all 4.2 million."""
    run = bars[bars["run_id"] == MEASURED_RUN]
    columns = list(bars.columns)
    batch = load.FACT_SLICES[BARS]

    def one_statement_per_row(connection):
        types = load.column_types(connection, BARS)
        statement = _upsert_sql("(VALUES (" + ", ".join(["%s"] * len(columns)) + ")) AS v(" + ", ".join(columns) + ")",
                                columns)
        with connection.connection.driver_connection.cursor() as cursor:
            cursor.executemany(statement, load.python_rows(run.head(SAMPLE), types))

    def staged_upsert(connection):  # T8's method: COPY into a staging table, then one merge
        connection.exec_driver_sql(f"CREATE TEMP TABLE stage_bars (LIKE {TABLE}) ON COMMIT DROP")
        load.copy_frame(connection, BARS, run, into="stage_bars")
        connection.exec_driver_sql(_upsert_sql("stage_bars", columns))

    def delete_then_copy(connection):  # keys kept and links checked row by row
        connection.exec_driver_sql(f"DELETE FROM {TABLE} WHERE {batch} AND run_id = '{MEASURED_RUN}'")
        load.copy_frame(connection, BARS, run)

    def delete_keys_aside(connection):  # like ours, but DELETE leaves 4.2 million dead rows behind
        connection.exec_driver_sql(f"DELETE FROM {TABLE} WHERE {batch}")
        constraints = load.keys_and_links(connection, BARS)
        for name, _ in constraints:
            connection.exec_driver_sql(f'ALTER TABLE {TABLE} DROP CONSTRAINT "{name}"')
        load.copy_frame(connection, BARS, bars)
        for name, definition in constraints:
            connection.exec_driver_sql(f'ALTER TABLE {TABLE} ADD CONSTRAINT "{name}" {definition}')

    def ours(connection):
        load.replace_slice(connection, BARS, bars)

    whole = len(bars)
    methods = [
        ("one upsert statement per row", one_statement_per_row, SAMPLE),
        ("stage, then one merge (T8's upsert)", staged_upsert, len(run)),
        ("DELETE, then COPY with keys and links in place", delete_then_copy, len(run)),
        ("DELETE, keys and links set aside during COPY", delete_keys_aside, whole),
        ("TRUNCATE, keys and links set aside during COPY (ours)", ours, whole),
    ]
    rows = []
    for name, action, measured_rows in methods:
        seconds = _timed(engine, action)
        print(f"  {name:<55} {measured_rows:>9,} rows in {seconds:6.1f} s", flush=True)
        rows.append({"method": name, "rows_measured": measured_rows, "seconds_measured": round(seconds, 1),
                     "seconds_for_all_bars": round(seconds * whole / measured_rows)})
    table = pd.DataFrame(rows)
    table["times_slower_than_ours"] = (table["seconds_for_all_bars"] / table["seconds_for_all_bars"].iloc[-1]).round(1)
    return table


def key_costs(engine: sa.Engine) -> pd.DataFrame:
    """Bytes and index sizes of fact_bar_1m's text keys, against whole-number keys of the same rows."""
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            connection.exec_driver_sql(f"SET LOCAL maintenance_work_mem = '{load.LOAD_MEMORY}'")
            rows = connection.exec_driver_sql(f"SELECT count(*) FROM {TABLE}").scalar()
            widths = connection.exec_driver_sql(
                f"SELECT avg(pg_column_size(bar_id)), avg(pg_column_size(run_id)), avg(pg_column_size(security_id)), "
                f"avg(pg_column_size(source_file)) FROM {TABLE}").one()
            indexes = connection.exec_driver_sql(
                "SELECT c.relname, pg_relation_size(i.indexrelid) FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid "
                f"WHERE i.indrelid = '{TABLE}'::regclass ORDER BY c.relname").all()
            # The same rows keyed by numbers: each run, security and file numbered 1, 2, 3 ..., each bar by
            # its row number. Real, distinct values, so each index is as unique as the text one it stands for.
            connection.exec_driver_sql(f"""
                CREATE TEMP TABLE number_keys ON COMMIT DROP AS
                WITH runs AS (SELECT run_id, row_number() OVER (ORDER BY run_id)::smallint AS k FROM dw.dim_run),
                     securities AS (SELECT security_id, row_number() OVER (ORDER BY security_id)::smallint AS k
                                    FROM dw.dim_symbol),
                     files AS (SELECT source_file, row_number() OVER (ORDER BY source_file)::smallint AS k
                               FROM dw.source_file_catalog)
                SELECT row_number() OVER ()::bigint AS bar_key, r.k AS run_key, s.k AS security_key,
                       b.bar_start_utc, f.k AS file_key, b.source_row
                FROM {TABLE} b JOIN runs r USING (run_id) JOIN securities s USING (security_id)
                     JOIN files f USING (source_file)""")
            sizes = {}
            for name, columns in [("bar_key", "bar_key"), ("run_security_start", "run_key, security_key, bar_start_utc"),
                                  ("file_row", "file_key, source_row")]:
                connection.exec_driver_sql(f"CREATE UNIQUE INDEX number_keys_{name} ON number_keys ({columns})")
                sizes[name] = connection.exec_driver_sql(f"SELECT pg_relation_size('number_keys_{name}')").scalar()
        finally:
            transaction.rollback()
    text_index = dict(indexes)
    mb = 1024 * 1024
    bar_id, run_id, security_id, source_file = (float(width) for width in widths)
    return pd.DataFrame([
        {"what": "bar_id, per row", "text_key": f"{bar_id:.0f} bytes", "number_key": "8 bytes (bigint)",
         "extra_for_all_bars_mb": round((bar_id - 8) * rows / mb)},
        {"what": "run_id + security_id + source_file, per row", "text_key": f"{run_id + security_id + source_file:.0f} bytes",
         "number_key": "6 bytes (three smallint)", "extra_for_all_bars_mb": round((run_id + security_id + source_file - 6) * rows / mb)},
        {"what": "primary key index (bar_id)", "text_key": f"{text_index['fact_bar_1m_pkey'] / mb:.0f} MB",
         "number_key": f"{sizes['bar_key'] / mb:.0f} MB", "extra_for_all_bars_mb": round((text_index['fact_bar_1m_pkey'] - sizes['bar_key']) / mb)},
        {"what": "unique (run_id, security_id, bar_start_utc)",
         "text_key": f"{text_index['fact_bar_1m_run_id_security_id_bar_start_utc_key'] / mb:.0f} MB",
         "number_key": f"{sizes['run_security_start'] / mb:.0f} MB",
         "extra_for_all_bars_mb": round((text_index['fact_bar_1m_run_id_security_id_bar_start_utc_key'] - sizes['run_security_start']) / mb)},
        {"what": "unique (source_file, source_row)", "text_key": f"{text_index['fact_bar_1m_source_file_source_row_key'] / mb:.0f} MB",
         "number_key": f"{sizes['file_row'] / mb:.0f} MB",
         "extra_for_all_bars_mb": round((text_index['fact_bar_1m_source_file_source_row_key'] - sizes['file_row']) / mb)},
    ])


def vacuum_bars(engine: sa.Engine) -> None:
    """The rolled-back COPYs left dead rows in the bars table: free their space (VACUUM cannot run in a transaction)."""
    with engine.connect() as connection:
        connection.execution_options(isolation_level="AUTOCOMMIT").exec_driver_sql(f"VACUUM (ANALYZE) {TABLE}")


def main(argv=None) -> int:
    """Key costs first, on the indexes as a load built them: a rolled-back COPY into the indexes leaves
    space behind in them, so measured after the load methods they would look larger than they are."""
    keys_only = "--keys-only" in (sys.argv[1:] if argv is None else argv)
    engine = warehouse.engine()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    try:
        before = load.checksums(engine, [BARS])
        print("key costs:", flush=True)
        keys = key_costs(engine)
        keys.to_csv(EVIDENCE / "key_costs.csv", index=False, lineterminator="\n")
        print(keys.to_string(index=False))
        if not keys_only:
            curated, flattened = load.saved_tables()
            bars = load.fact_frames(curated, flattened)[BARS]
            print("load methods (each rolled back):", flush=True)
            methods = load_methods(engine, bars)
            methods.to_csv(EVIDENCE / "load_methods.csv", index=False, lineterminator="\n")
            print(methods.to_string(index=False))
            vacuum_bars(engine)
        assert load.checksums(engine, [BARS]) == before, "a measurement changed the warehouse"
    finally:
        engine.dispose()
    print("the warehouse is unchanged (same checksum); written to docs/evidence/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
