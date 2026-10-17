"""Run the implemented preparation steps, optionally loading Postgres."""
import os
import time
from pathlib import Path

from psycopg import sql
from sqlalchemy import create_engine, text

from . import cleaning as c


def prepare(raw_dir):
    """Yield prepared tables and the curated outputs: bars and rejects (T15), daily bars and the vendor check (T16),
    and the four metrics (T17)."""
    checks = c.check_raw_files(raw_dir)
    if not checks['unchanged'].all():
        raise ValueError('Raw files differ from SHA256SUMS')
    calendar = c.clean_calendar(c.read_calendar(raw_dir / 'exchange_calendar.csv'))
    symbols = c.clean_symbols(c.read_symbols(raw_dir / 'symbols.csv'))
    history = c.clean_symbol_history(c.read_symbol_history(raw_dir / 'symbol_history.csv'))
    runs = c.clean_sim_runs(c.read_sim_runs(raw_dir / 'sim_runs.json'))
    events = c.flag_unlisted_events(c.clean_events(c.read_events(raw_dir / 'events.json')), symbols, history)
    zone = calendar['timezone'].iloc[0]
    versions = c.build_symbol_versions(symbols, history, runs)
    yield 'exchange_calendar', calendar
    yield 'symbols', symbols
    yield 'symbol_history', history
    yield 'symbol_versions', versions
    yield 'sim_runs_timed', runs.assign(created_at_local=runs['created_at_utc'].dt.tz_convert(zone))
    events_timed = events.assign(event_time_local=events['event_time_utc'].dt.tz_convert(zone))
    events_resolved = c.resolve_symbols(events_timed, versions, 'ticker_as_traded', 'event_date')
    yield 'events_resolved', events_resolved
    vendor = c.clean_vendor(c.read_vendor(raw_dir / 'vendor_daily.csv'))
    vendor_resolved = c.resolve_symbols(vendor, versions, 'ticker_as_traded', 'date')
    yield 'vendor_resolved', vendor_resolved
    expected_days = c.expected_company_days(calendar, symbols, history, runs)
    yield 'expected_company_days', expected_days
    bars = c.read_bars(raw_dir / 'bars_1m.parquet')
    flagged = c.flag_bars(bars, zone)
    del bars
    timed = c.add_bar_clock(flagged, calendar)
    del flagged
    resolved = c.resolve_bars(timed, versions, runs)
    del timed
    checked = c.assign_reject_reason(c.flag_duplicates(c.flag_session(resolved, calendar)))
    del resolved
    adjusted = c.add_split_adjustment(checked, events_resolved)
    yield 'bars_adjusted', adjusted
    rejects = c.build_rejects(checked, events_resolved, c.event_payloads(raw_dir / 'events.json'))
    yield 'rejects', rejects
    del checked
    canonical = c.build_canonical_bars(adjusted)
    del adjusted
    yield 'canonical_bars', canonical
    daily = c.build_daily_bars(canonical)
    yield 'daily_derived', daily
    reconciliation = c.reconcile_daily(daily, vendor_resolved)
    yield 'reconciliation', reconciliation
    yield 'metrics', c.build_metrics(canonical, rejects, daily, reconciliation, expected_days, calendar, events_resolved)


def copy_rows(table, connection, keys, rows):
    """Use PostgreSQL COPY rather than millions of individual INSERT statements."""
    statement = sql.SQL('COPY {} ({}) FROM STDIN').format(
        sql.Identifier(table.schema, table.name),
        sql.SQL(', ').join(map(sql.Identifier, keys)))
    with connection.connection.driver_connection.cursor() as cursor:
        with cursor.copy(statement) as copy:
            for row in rows:
                copy.write_row(row)


# pandas turns every value it loads into a Python object first, so tables are loaded in slices of this
# many rows: all in the same transaction, but without holding the whole table as objects at once.
ROWS_PER_LOAD = 200_000

# The curated milestone outputs, committed under output/; every other table goes to data/silver/.
PRIMARY_KEYS = {'canonical_bars': ['bar_id'], 'rejects': ['source_file', 'source_row'],
                'daily_derived': c.DAILY_KEY, 'reconciliation': c.DAILY_KEY}
# Written as CSV to output/; metrics has no primary key, because its summary rows have no date.
CSV_OUTPUTS = {'reconciliation', 'metrics'}


def save_tables(tables, silver_dir, curated_dir, connection=None):
    counts = {}
    for name, frame in tables:
        if name == 'canonical_bars':
            c.write_canonical_bars(frame, curated_dir / name)
            where = f'{curated_dir.name}/{name}/, one file per run'
        elif name in CSV_OUTPUTS:
            c.write_verified_csv(frame, curated_dir / f'{name}.csv')
            where = f'{curated_dir.name}/{name}.csv'
        elif name in PRIMARY_KEYS:
            c.write_verified_parquet(frame, curated_dir / f'{name}.parquet', compression='zstd')
            where = f'{curated_dir.name}/{name}.parquet'
        else:
            c.write_verified_parquet(frame, silver_dir / f'{name}.parquet')
            where = f'{silver_dir.parent.name}/{silver_dir.name}/'
        if connection is not None:
            # Postgres stores instants in UTC, so local times are stored as the exchange's wall-clock
            # time without a zone; duration fields use integer nanoseconds.
            database_frame = frame.copy(deep=False)
            for column in frame.select_dtypes(include=['datetimetz']).columns:
                if str(frame[column].dt.tz) != 'UTC':
                    database_frame[column] = frame[column].dt.tz_localize(None)
            for column in frame.select_dtypes(include=['timedelta']).columns:
                database_frame[column] = frame[column].astype('int64').astype('Int64').mask(frame[column].isna())
            for first_row in range(0, max(len(database_frame), 1), ROWS_PER_LOAD):
                database_frame.iloc[first_row:first_row + ROWS_PER_LOAD].to_sql(
                    name, connection, schema='marketsim', if_exists='replace' if first_row == 0 else 'append',
                    index=False, method=copy_rows)
            if name in PRIMARY_KEYS:
                connection.execute(text(f'ALTER TABLE marketsim."{name}" ADD PRIMARY KEY ('
                                        + ', '.join(PRIMARY_KEYS[name]) + ')'))
            actual = connection.execute(text(f'SELECT count(*) FROM marketsim."{name}"')).scalar_one()
            if actual != len(frame):
                raise ValueError(f'{name}: database row count differs')
        counts[name] = len(frame)
        print(f'{name}: {len(frame):,} rows; read back and verified in {where}', flush=True)
    return counts


def main():
    start = time.monotonic()
    root = Path(__file__).resolve().parents[1]
    raw_dir, silver_dir, curated_dir = root / 'data/raw', root / 'data/silver', root / 'output'
    url = os.environ.get('DATABASE_URL')
    if url:
        engine = create_engine(url)
        try:
            with engine.begin() as connection:
                connection.execute(text('CREATE SCHEMA IF NOT EXISTS marketsim'))
                counts = save_tables(prepare(raw_dir), silver_dir, curated_dir, connection)
        finally:
            engine.dispose()
        where = 'written and loaded into PostgreSQL (schema marketsim)'
    else:
        counts = save_tables(prepare(raw_dir), silver_dir, curated_dir)
        where = 'written (no DATABASE_URL, so PostgreSQL was not loaded)'
    print(f'Done: {len(counts)} tables {where} in {time.monotonic() - start:.0f} s.', flush=True)


if __name__ == '__main__':
    main()
