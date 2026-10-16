"""Run the implemented preparation steps, optionally loading Postgres."""
import os
from pathlib import Path

import pandas as pd
from psycopg import sql
from sqlalchemy import create_engine, text

from . import cleaning as c


def prepare(raw_dir):
    """Yield prepared tables through T14; the canonical table and metrics come in T15–T17."""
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
    yield 'vendor_resolved', c.resolve_symbols(vendor, versions, 'ticker_as_traded', 'date')
    yield 'expected_company_days', c.expected_company_days(calendar, symbols, history, runs)
    bars = c.read_bars(raw_dir / 'bars_1m.parquet')
    flagged = c.flag_bars(bars, zone)
    del bars
    timed = c.add_bar_clock(flagged, calendar)
    del flagged
    resolved = c.resolve_bars(timed, versions, runs)
    del timed
    checked = c.assign_reject_reason(c.flag_duplicates(c.flag_session(resolved, calendar)))
    yield 'bars_adjusted', c.add_split_adjustment(checked, events_resolved)
    yield 'rejects', c.build_rejects(checked, events_resolved, c.event_payloads(raw_dir / 'events.json'))


def copy_rows(table, connection, keys, rows):
    """Use PostgreSQL COPY rather than millions of individual INSERT statements."""
    statement = sql.SQL('COPY {} ({}) FROM STDIN').format(
        sql.Identifier(table.schema, table.name),
        sql.SQL(', ').join(map(sql.Identifier, keys)))
    with connection.connection.driver_connection.cursor() as cursor:
        with cursor.copy(statement) as copy:
            for row in rows:
                copy.write_row(row)


def save_tables(tables, output_dir, connection=None):
    output_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, frame in tables:
        path = output_dir / f'{name}.parquet'
        temporary = path.with_suffix('.tmp.parquet')
        frame.to_parquet(temporary, index=False)
        pd.testing.assert_frame_equal(pd.read_parquet(temporary), frame)
        temporary.replace(path)
        if connection is not None:
            # Postgres stores instants in UTC; duration fields use integer nanoseconds.
            database_frame = frame.copy(deep=False)
            for column in frame.select_dtypes(include=['timedelta']).columns:
                database_frame[column] = frame[column].astype('int64').astype('Int64').mask(frame[column].isna())
            database_frame.to_sql(name, connection, schema='marketsim', if_exists='replace',
                         index=False, chunksize=50_000, method=copy_rows)
            actual = connection.execute(text(f'SELECT count(*) FROM marketsim."{name}"')).scalar_one()
            if actual != len(frame):
                raise ValueError(f'{name}: database row count differs')
        counts[name] = len(frame)
        print(f'{name}: {len(frame):,} rows; Parquet verified', flush=True)
    return counts


def main():
    root = Path(__file__).resolve().parents[1]
    raw_dir, output_dir = root / 'data/raw', root / 'data/silver'
    url = os.environ.get('DATABASE_URL')
    if url:
        engine = create_engine(url)
        try:
            with engine.begin() as connection:
                connection.execute(text('CREATE SCHEMA IF NOT EXISTS marketsim'))
                save_tables(prepare(raw_dir), output_dir, connection)
        finally:
            engine.dispose()
    else:
        save_tables(prepare(raw_dir), output_dir)


if __name__ == '__main__':
    main()
