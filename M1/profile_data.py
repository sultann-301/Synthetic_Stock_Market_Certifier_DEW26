"""Read-only, full-data initial profiling of the six MarketSim input files."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

FILES = ['bars_1m.parquet', 'exchange_calendar.csv', 'sim_runs.json',
         'symbol_history.csv', 'symbols.csv', 'vendor_daily.csv']
KEYS = [['run_id', 'ticker', 'ts'], ['date'], ['run_id'],
        ['security_id', 'change_type', 'effective_date'], ['security_id'],
        ['run_id', 'date', 'ticker']]


def records(frame):
    return json.loads(frame.to_json(orient='records', date_format='iso'))


def parse_bar_timestamps(series):
    """Honor explicit offsets; interpret naive timestamps as exchange-local."""
    aware = series.str.contains(r'(?:Z|[+-]\d{2}:?\d{2})$', regex=True, na=False)
    slash = series.str.contains('/', regex=False, na=False) & ~aware
    result = pd.Series(pd.NaT, index=series.index, dtype='datetime64[ns, UTC]')
    result.loc[aware] = pd.to_datetime(series.loc[aware], format='mixed', errors='coerce', utc=True)
    for mask, fmt in [(slash, '%d/%m/%Y %H:%M'), (~aware & ~slash, '%Y-%m-%d %H:%M:%S')]:
        parsed = pd.to_datetime(series.loc[mask], format=fmt, errors='coerce')
        result.loc[mask] = parsed.dt.tz_localize('America/New_York', ambiguous='NaT', nonexistent='NaT').dt.tz_convert('UTC')
    return result


def profile(frame, path, key):
    columns = []
    for name, series in frame.items():
        if series.dtype == object:
            series = series.map(lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x)
        row = dict(column=name, dtype=str(series.dtype), missing=int(series.isna().sum()),
                   missing_pct=round(float(series.isna().mean() * 100), 4),
                   distinct=int(series.nunique()))
        if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
            row.update({k: (float(v) if pd.notna(v) and np.isfinite(v) else None)
                        for k, v in series.describe(percentiles=[.01, .25, .5, .75, .99]).items()})
            row['nonfinite'] = int((series.notna() & ~np.isfinite(series)).sum())
        else:
            row['top_values'] = {str(k): int(v) for k, v in series.astype(str).value_counts().head(5).items()}
        if name in ['ts', 'received_at', 'date', 'effective_date', 'listing_date', 'delisting_date', 'created_at', 'window.start', 'window.end']:
            parsed = parse_bar_timestamps(series) if name == 'ts' else pd.to_datetime(series, format='mixed', errors='coerce', utc=True)
            row.update(first=str(parsed.min()), last=str(parsed.max()),
                       invalid_dates=int((series.notna() & parsed.isna()).sum()))
        columns.append(row)
    # JSON arrays are serialized only in the profiling view; source records remain intact.
    comparable = frame.map(lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x)
    return dict(file=path.name, bytes=path.stat().st_size,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(), rows=len(frame),
                columns=len(frame.columns), key=key,
                duplicate_rows=int(comparable.duplicated().sum()),
                duplicate_key_rows=int(frame.duplicated(key, keep=False).sum()),
                extra_key_rows=int(frame.duplicated(key).sum()),
                column_profile=columns, sample=records(frame.head(5)))


def inspect(data):
    bars, calendar, runs, history, symbols, vendor = [data[f] for f in FILES]
    checks = []

    def check(file, name, mask, frame, note=''):
        checks.append(dict(file=file, check=name, affected_rows=int(mask.sum()),
                           note=note, examples=records(frame.loc[mask].head(5))))

    for file, frame in [('bars_1m.parquet', bars), ('vendor_daily.csv', vendor)]:
        check(file, 'OHLC envelope invalid',
              (frame.high < frame[['open', 'close', 'low']].max(axis=1)) |
              (frame.low > frame[['open', 'close', 'high']].min(axis=1)), frame)
        check(file, 'Nonpositive prices', (frame[['open', 'high', 'low', 'close']] <= 0).any(axis=1), frame)
        check(file, 'Negative volume', frame.volume < 0, frame)
        check(file, 'Zero volume', frame.volume == 0, frame, 'Review as a possible no-trade bar, not automatically an error.')
        check(file, 'Unknown run', ~frame.run_id.isin(runs.run_id), frame)
        known = set(symbols.ticker) | set(history.loc[history.change_type == 'ticker', 'old_value']) | set(history.loc[history.change_type == 'ticker', 'new_value']) | set(runs['universe.index.ticker'])
        check(file, 'Unknown ticker including history/index', ~frame.ticker.isin(known), frame)
    check('symbols.csv', 'Ticker differs from uppercase', symbols.ticker != symbols.ticker.str.upper(), symbols)
    check('symbol_history.csv', 'Unknown security_id', ~history.security_id.isin(symbols.security_id), history)
    check('sim_runs.json', 'Annual sigma greater than 1', runs['parameters.volatility.sigma_annual'] > 1, runs,
          'Heuristic unit/outlier flag. Confirm intended units before changing values.')

    ts = parse_bar_timestamps(bars.ts)
    local = ts.dt.tz_convert('America/New_York')
    check('bars_1m.parquet', 'Unparseable timestamp', ts.isna(), bars)
    received = pd.to_datetime(bars.received_at, errors='coerce', utc=True)
    check('bars_1m.parquet', 'Receipt precedes bar start', received < ts, bars)
    dates = local.dt.tz_localize(None).dt.strftime('%Y-%m-%d')
    print('Timestamps parsed; checking sessions and daily coverage.', flush=True)
    cal = calendar.set_index('date')
    trading = dates.map(cal.is_trading_day).eq(True)
    check('bars_1m.parquet', 'Date absent or nontrading in supplied calendar', ts.notna() & ~trading, bars)
    minute = local.dt.hour * 60 + local.dt.minute
    opens = pd.to_datetime(dates.map(cal.session_open), format='%H:%M', errors='coerce')
    closes = pd.to_datetime(dates.map(cal.session_close), format='%H:%M', errors='coerce')
    open_min = opens.dt.hour * 60 + opens.dt.minute
    close_min = closes.dt.hour * 60 + closes.dt.minute
    check('bars_1m.parquet', 'Outside session [open, close)', (minute < open_min) | (minute >= close_min), bars,
          'Assumes timestamps label minute starts; a close-stamped feed requires a different boundary.')
    check('bars_1m.parquet', 'Timestamp off minute grid', ts.notna() & ((local.dt.second != 0) | (local.dt.microsecond != 0)), bars)
    work = bars.assign(date=dates, _ts=ts).sort_values('_ts')
    daily = work.groupby(['run_id', 'date', 'ticker']).agg(
        open=('open', 'first'), high=('high', 'max'), low=('low', 'min'),
        close=('close', 'last'), volume=('volume', 'sum'),
        rows=('ts', 'size'), unique_minutes=('ts', 'nunique')).reset_index()
    duration = pd.to_datetime(calendar.session_close, format='%H:%M') - pd.to_datetime(calendar.session_open, format='%H:%M')
    expected = pd.Series(duration.dt.total_seconds().to_numpy() / 60, index=calendar.date)
    daily['expected_minutes'] = daily.date.map(expected)
    daily['missing_minutes'] = daily.expected_minutes - daily.unique_minutes
    print(f'Aggregated {len(daily):,} observed daily groups; reconciling vendor data.', flush=True)
    check('bars_1m.parquet', 'Observed day has minute-count mismatch', daily.missing_minutes != 0, daily,
          'Only observed run/date/ticker groups; does not infer entirely absent days or listing eligibility.')
    for file, frame, ds in [('bars_1m.parquet', bars, dates), ('vendor_daily.csv', vendor, vendor.date)]:
        windows = runs.drop_duplicates('run_id').set_index('run_id')
        check(file, 'Outside configured run window',
              (ds < frame.run_id.map(windows['window.start'])) | (ds > frame.run_id.map(windows['window.end'])), frame)
    merged = daily.merge(vendor, on=['run_id', 'date', 'ticker'], how='outer', suffixes=('_bars', '_vendor'), indicator=True)
    check('cross_file', 'Daily keys absent from one source', merged._merge != 'both', merged)
    for col in ['open', 'high', 'low', 'close', 'volume']:
        tolerance = 0 if col == 'volume' else .011
        check('cross_file', f'Daily {col} mismatch', (merged._merge == 'both') &
              ((merged[f'{col}_bars'] - merged[f'{col}_vendor']).abs() > tolerance), merged,
              f'Absolute tolerance {tolerance}; duplicate vendor keys remain visible, no deduplication.')
    coverage = work.groupby('run_id').agg(rows=('ticker', 'size'), tickers=('ticker', 'nunique'),
                                         dates=('date', 'nunique'), first=('_ts', 'min'), last=('_ts', 'max')).reset_index()
    return checks, daily, coverage


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path.home() / 'Downloads/marketsim-pack-v1')
    parser.add_argument('--output-dir', type=Path, default=Path(__file__).parent / 'reports')
    args = parser.parse_args()
    data, profiles = {}, []
    for file, key in zip(FILES, KEYS):
        path = args.data_dir / file
        if file.endswith('.parquet'):
            frame = pd.read_parquet(path)
        elif file.endswith('.json'):
            raw = json.loads(path.read_text())
            if not isinstance(raw, list) or not all(isinstance(r, dict) for r in raw):
                raise ValueError('sim_runs.json must be a list of objects')
            frame = pd.json_normalize(raw)
        else:
            frame = pd.read_csv(path)
        data[file] = frame
        profiles.append(profile(frame, path, key))
        print(f'{file}: {len(frame):,} rows, {len(frame.columns)} columns', flush=True)
    checks, daily, coverage = inspect(data)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    result = dict(source_directory=str(args.data_dir.resolve()),
                  versions=dict(pandas=pd.__version__, numpy=np.__version__),
                  files=profiles, checks=checks, bars_by_run=records(coverage))
    # Round-trip catches non-JSON values before publishing the report.
    encoded = json.dumps(result, default=lambda x: x.item() if isinstance(x, np.generic) else str(x), allow_nan=False, indent=2)
    assert len(json.loads(encoded)['files']) == 6
    (args.output_dir / 'profiles.json').write_text(encoded + '\n')
    pd.DataFrame([dict(file=p['file'], **c) for p in profiles for c in p['column_profile']]).to_csv(args.output_dir / 'column_profiles.csv', index=False)
    pd.DataFrame([{k: v for k, v in c.items() if k != 'examples'} for c in checks]).to_csv(args.output_dir / 'quality_checks.csv', index=False)
    daily.to_csv(args.output_dir / 'bars_daily_coverage.csv', index=False)
    lines = ['# Initial data inspection', '', 'Full scan of the six requested files. No source records were modified.', '',
             '## Inventory', '', '| File | Rows | Columns | Exact extra duplicates | Rows in duplicate key groups |', '|---|---:|---:|---:|---:|']
    for p in profiles:
        lines.append(f"| {p['file']} | {p['rows']:,} | {p['columns']} | {p['duplicate_rows']} | {p['duplicate_key_rows']} |")
    lines += ['', '## Checks with findings', '', '| File | Check | Affected rows |', '|---|---|---:|']
    for c in checks:
        if c['affected_rows']:
            lines.append(f"| {c['file']} | {c['check']} | {c['affected_rows']:,} |")
    for p in profiles:
        lines += ['', f"## {p['file']}", '', f"Candidate key: `{', '.join(p['key'])}`.", '', '| Column | Inferred type | Missing | Distinct |', '|---|---|---:|---:|']
        for c in p['column_profile']:
            lines.append(f"| {c['column']} | {c['dtype']} | {c['missing']} | {c['distinct']} |")
    lines += ['', '## Method and limits', '',
              '- CSV types are inferred. Empty fields count as missing; missing delisting dates and calendar notes may be expected.',
              '- Nested run fields are flattened with dotted names. Arrays remain arrays in JSON samples.',
              '- Explicit timestamp offsets/Z are honored. Naive ts values are interpreted in America/New_York, inferred from session stamps and receipt times. Slash dates use day/month/year. Timestamp ranges are normalized to UTC. Sessions assume minute-start stamps and exclude session close. Invalid timestamps are excluded from temporal comparisons and daily aggregation and reported separately.',
              '- Minute coverage counts unique timestamps within observed daily groups. Entirely absent groups and listing/delisting eligibility need a separate lifecycle-aware completeness check.',
              '- Daily OHLCV uses chronological first non-null open, maximum high, minimum low, last non-null close and summed volume (pandas skips null values). Vendor keys are joined as supplied; duplicates can multiply matched rows. Minute uniqueness uses the raw ts field, so equivalent timestamps in different formats can be counted separately.',
              '- Price comparison tolerance is 0.011 to allow cent rounding. Volume tolerance is zero.',
              '- Examples (up to five per check), SHA-256 source fingerprints, numeric percentiles and run coverage are in profiles.json. All zero-result checks are retained in quality_checks.csv.',
              '- No market-calendar verification, corrections, outlier removal, or model-performance conclusions were attempted.']
    (args.output_dir / 'inspection_report.md').write_text('\n'.join(lines) + '\n')
    print(f'Reports saved to {args.output_dir.resolve()}')


if __name__ == '__main__':
    main()
