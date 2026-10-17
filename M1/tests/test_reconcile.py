import tempfile
import unittest
from pathlib import Path

import pandas as pd

from marketsim.cleaning import (DAILY_COLUMNS, RECONCILIATION_COLUMNS, build_daily_bars, reconcile_daily,
                                write_verified_csv)


def minutes(rows):
    """A small canonical table with every column T16 reads; each row overrides the clean defaults."""
    base = {'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'ticker_as_traded': 'ARVT', 'trading_date': '2025-01-02',
            'bar_start_utc': '2025-01-02T14:30:00Z', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5,
            'volume': 100, 'adj_factor': 1.0}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    for column in ['run_id', 'security_id', 'ticker_as_traded']:
        frame[column] = frame[column].astype('string')
    frame['trading_date'] = pd.to_datetime(frame['trading_date'])
    frame['bar_start_utc'] = pd.to_datetime(frame['bar_start_utc'], utc=True)
    frame['adj_close'] = frame['close'] * frame['adj_factor']
    return frame


def daily(rows):
    """A small derived daily table in the T16 shape; each row overrides the clean defaults."""
    base = {'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'ticker_as_traded': 'ARVT', 'trading_date': '2025-01-02',
            'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 1000, 'adj_factor': 1.0, 'bars': 390}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    for column in ['run_id', 'security_id', 'ticker_as_traded']:
        frame[column] = frame[column].astype('string')
    frame['trading_date'] = pd.to_datetime(frame['trading_date'])
    frame['adj_close'] = frame['close'] * frame['adj_factor']
    return frame[DAILY_COLUMNS]


def vendor(rows):
    """A small vendor table as T11 resolves it; each row overrides the clean defaults."""
    base = {'run_id': 'RUN-2025A', 'date': '2025-01-02', 'ticker_as_traded': 'ARVT', 'security_id': 'SEC001',
            'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 1000}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    frame.insert(0, 'source_row', range(len(frame)))
    for column in ['run_id', 'ticker_as_traded', 'security_id']:
        frame[column] = frame[column].astype('string')
    frame['date'] = pd.to_datetime(frame['date'])
    frame['vendor_issue'] = pd.Series(pd.NA, index=frame.index, dtype='string')
    frame['flag_unknown_symbol'] = pd.Series(False, index=frame.index, dtype='boolean')
    return frame


class DailyBarTests(unittest.TestCase):
    def test_first_open_extremes_last_close_and_total_volume_by_minute_not_row_order(self):
        frame = minutes([
            {'bar_start_utc': '2025-01-02T14:31:00Z', 'open': 10.10, 'high': 10.40, 'low': 10.00, 'close': 10.30, 'volume': 200},
            {'bar_start_utc': '2025-01-02T14:32:00Z', 'open': 10.30, 'high': 10.35, 'low': 10.05, 'close': 10.25, 'volume': 300},
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'open': 10.00, 'high': 10.20, 'low': 9.90, 'close': 10.10, 'volume': 100},
            {'run_id': 'RUN-2025B', 'open': 20.0, 'high': 21.0, 'low': 19.0, 'close': 20.5, 'volume': 7},
            {'security_id': 'SEC010', 'ticker_as_traded': 'JORV', 'trading_date': '2025-03-31', 'adj_factor': 0.5,
             'bar_start_utc': '2025-03-31T19:59:00Z', 'open': 386.82, 'high': 386.85, 'low': 386.70, 'close': 386.73, 'volume': 500},
            {'security_id': 'SEC010', 'ticker_as_traded': 'JORV', 'trading_date': '2025-03-31', 'adj_factor': 0.5,
             'bar_start_utc': '2025-03-31T19:58:00Z', 'open': 386.87, 'high': 386.90, 'low': 386.80, 'close': 386.82, 'volume': 1000},
        ])
        out = build_daily_bars(frame)
        self.assertEqual(list(out.columns), DAILY_COLUMNS)
        self.assertEqual(out[['run_id', 'security_id']].values.tolist(),
                         [['RUN-2025A', 'SEC001'], ['RUN-2025A', 'SEC010'], ['RUN-2025B', 'SEC001']])
        self.assertEqual(out['open'].tolist(), [10.00, 386.87, 20.0])
        self.assertEqual(out['high'].tolist(), [10.40, 386.90, 21.0])
        self.assertEqual(out['low'].tolist(), [9.90, 386.70, 19.0])
        self.assertEqual(out['close'].tolist(), [10.25, 386.73, 20.5])
        self.assertEqual(out['volume'].tolist(), [600, 1500, 7])
        self.assertEqual(out['bars'].tolist(), [3, 2, 1])
        self.assertEqual(out['ticker_as_traded'].tolist(), ['ARVT', 'JORV', 'ARVT'])
        self.assertEqual(out['adj_factor'].tolist(), [1.0, 0.5, 1.0])
        self.assertEqual(out['adj_close'].tolist(), [10.25, 193.365, 20.5])

    def test_a_day_with_two_factors_stops(self):
        frame = minutes([{}, {'bar_start_utc': '2025-01-02T14:31:00Z', 'adj_factor': 0.5}])
        with self.assertRaises(AssertionError):
            build_daily_bars(frame)


class ReconcileTests(unittest.TestCase):
    def test_prices_within_half_a_cent_inclusive_and_volume_exact(self):
        ours = daily([
            {},
            {'security_id': 'SEC002', 'ticker_as_traded': 'BELX'},
            {'security_id': 'SEC003', 'ticker_as_traded': 'CORB'},
            {'security_id': 'SEC004', 'ticker_as_traded': 'DALN'},
            # RUN-2025A JORV on 14 January: 456.29 x 0.5 = 228.145, exactly half a cent from the vendor's 228.14
            {'security_id': 'SEC010', 'ticker_as_traded': 'JORV', 'trading_date': '2025-01-14', 'adj_factor': 0.5,
             'open': 456.29, 'high': 460.00, 'low': 452.10, 'close': 457.29, 'volume': 1000},
        ])
        theirs = vendor([
            {},
            {'security_id': 'SEC002', 'ticker_as_traded': 'BELX', 'close': 10.51},
            {'security_id': 'SEC003', 'ticker_as_traded': 'CORB', 'volume': 1001},
            {'security_id': 'SEC004', 'ticker_as_traded': 'DALN', 'high': 11.01, 'volume': 995},
            {'security_id': 'SEC010', 'ticker_as_traded': 'JORV', 'date': '2025-01-14',
             'open': 228.14, 'high': 230.00, 'low': 226.05, 'close': 228.64, 'volume': 2000},
        ])
        out = reconcile_daily(ours, theirs)
        self.assertEqual(list(out.columns), RECONCILIATION_COLUMNS)
        self.assertEqual(out['status'].tolist(), ['matched', 'mismatched', 'mismatched', 'mismatched', 'matched'])
        self.assertEqual(out['mismatched_fields'].tolist(), ['', 'close', 'volume', 'high|volume', ''])
        # As delivered, the split company's raw prices are twice the vendor's and its volume half
        self.assertEqual(out['status_as_delivered'].tolist(), ['matched', 'mismatched', 'mismatched', 'mismatched', 'mismatched'])
        self.assertEqual(out['mismatched_fields_as_delivered'].iloc[4], 'open|high|low|close|volume')

    def test_volume_in_the_vendors_unit_is_rounded_half_to_even(self):
        fenm = {'security_id': 'SEC006', 'ticker_as_traded': 'FENM'}
        ours = daily([
            dict(fenm, trading_date='2025-01-02', volume=923979),
            dict(fenm, trading_date='2025-01-03', volume=923850),
            dict(fenm, trading_date='2025-01-06', volume=914850),
            dict(fenm, trading_date='2025-01-07', volume=950434),
            {},
        ])
        theirs = vendor([
            dict(fenm, date='2025-01-02', volume=9240),   # 9239.79 rounds to 9240
            dict(fenm, date='2025-01-03', volume=9238),   # 9238.5 rounds half to even: 9238
            dict(fenm, date='2025-01-06', volume=9149),   # 9148.5 rounds to 9148, not 9149
            dict(fenm, date='2025-01-07', volume=9504),
            {},
        ])
        out = reconcile_daily(ours, theirs)
        self.assertEqual(out['security_id'].tolist(), ['SEC001', 'SEC006', 'SEC006', 'SEC006', 'SEC006'])
        self.assertEqual(out['volume_unit'].tolist(), [1, 100, 100, 100, 100])
        self.assertEqual(out['status'].tolist(), ['matched', 'matched', 'matched', 'mismatched', 'matched'])
        self.assertEqual(out['mismatched_fields'].tolist(), ['', '', '', 'volume', ''])
        self.assertEqual(out['status_as_delivered'].tolist(), ['matched'] + ['mismatched'] * 4)

    def test_a_vendor_volume_larger_than_ours_is_not_a_unit(self):
        ours = daily([{'volume': 1000}, {'trading_date': '2025-01-03', 'volume': 2000}])
        theirs = vendor([{'volume': 100_000}, {'date': '2025-01-03', 'volume': 200_000}])
        out = reconcile_daily(ours, theirs)
        self.assertEqual(out['volume_unit'].tolist(), [1, 1])
        self.assertEqual(out['mismatched_fields'].tolist(), ['volume', 'volume'])

    def test_days_on_one_side_only_are_missing_not_compared(self):
        ours = daily([{}, {'trading_date': '2025-01-03', 'bars': 388}])
        theirs = vendor([{}, {'security_id': 'SEC002', 'ticker_as_traded': 'BELX', 'date': '2025-01-03'}])
        out = reconcile_daily(ours, theirs)
        self.assertEqual(out[['security_id', 'status']].values.tolist(),
                         [['SEC001', 'matched'], ['SEC001', 'missing_at_vendor'], ['SEC002', 'missing_in_ours']])
        self.assertEqual(out['status_as_delivered'].tolist(), out['status'].tolist())
        self.assertEqual(out['mismatched_fields'].tolist(), ['', '', ''])
        self.assertEqual(out['ticker_as_traded'].tolist(), ['ARVT', 'ARVT', 'BELX'])
        self.assertEqual(out['bars'].tolist()[:2], [390, 388])
        self.assertTrue(out[['vendor_open', 'vendor_volume']].iloc[1].isna().all())
        self.assertTrue(out[['derived_open', 'derived_volume', 'bars', 'adj_factor']].iloc[2].isna().all())
        self.assertEqual(out['volume_unit'].tolist(), [1, 1, 1])


class CsvTests(unittest.TestCase):
    def test_reconciliation_csv_has_unix_lines_and_is_identical_on_rerun(self):
        out = reconcile_daily(daily([{}, {'trading_date': '2025-01-03'}]),
                              vendor([{}, {'security_id': 'SEC002', 'ticker_as_traded': 'BELX', 'close': 10.51}]))
        with tempfile.TemporaryDirectory() as folder:
            first, second = Path(folder) / 'one.csv', Path(folder) / 'two.csv'
            write_verified_csv(out, first)
            write_verified_csv(out, second)
            self.assertEqual(first.read_bytes(), second.read_bytes())
            self.assertNotIn(b'\r\n', first.read_bytes())
            self.assertEqual(first.read_text().splitlines()[0], ','.join(RECONCILIATION_COLUMNS))
            self.assertIn('RUN-2025A,SEC001,ARVT,2025-01-03,missing_at_vendor,,missing_at_vendor,,390,1.0,1,',
                          first.read_text())

    def test_a_null_in_a_text_column_stops_the_write(self):
        frame = pd.DataFrame({'status': pd.Series(['matched', pd.NA], dtype='string')})
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(AssertionError):
                write_verified_csv(frame, Path(folder) / 'bad.csv')


if __name__ == '__main__':
    unittest.main()
