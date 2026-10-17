import json
import math
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from marketsim.cleaning import (METRIC_COLUMNS, bar_completeness, build_metrics, expected_bars, late_rate, ohlc_validity,
                                received_bars, reconciliation_rates, rejected_rate, write_verified_csv)


def table(rows, strings=(), dates=()):
    frame = pd.DataFrame(rows)
    for column in strings:
        frame[column] = frame[column].astype('string')
    for column in dates:
        frame[column] = pd.to_datetime(frame[column])
    return frame


def by_scope(rows):
    """{run_id or 'all': (numerator, denominator, value)} for the summary rows of one metric."""
    summary = rows[rows['scope'].isin(['run', 'all'])]
    return {('all' if s == 'all' else r): (n, d, v) for s, r, n, d, v in
            summary[['scope', 'run_id', 'numerator', 'denominator', 'value']].itertuples(index=False)}


class ExpectedBarsTests(unittest.TestCase):
    def test_session_minutes_minus_announced_halt_minutes_in_every_run(self):
        days = table([
            {'run_id': 'RUN-2025A', 'date': '2025-01-02', 'ticker': 'ARVT', 'security_id': 'SEC001'},
            {'run_id': 'RUN-2025A', 'date': '2025-02-12', 'ticker': 'GALR', 'security_id': 'SEC007'},
            {'run_id': 'RUN-2025B', 'date': '2025-02-12', 'ticker': 'GALR', 'security_id': 'SEC007'},
            {'run_id': 'RUN-2025A', 'date': '2025-02-13', 'ticker': 'GALR', 'security_id': 'SEC007'},
            {'run_id': 'RUN-2025A', 'date': '2025-04-17', 'ticker': 'INDEX', 'security_id': 'INDEX'},
        ], strings=['run_id', 'ticker', 'security_id'], dates=['date'])
        calendar = table([{'date': d, 'session_minutes': m} for d, m in
                          [('2025-01-02', 390), ('2025-02-12', 390), ('2025-02-13', 390), ('2025-04-17', 210)]], dates=['date'])
        events = table([
            {'event_id': 'EV0012', 'type': 'halt', 'security_id': 'SEC007', 'event_date': '2025-02-12', 'halt_minutes': 45},
            {'event_id': 'EV0001', 'type': 'earnings', 'security_id': 'SEC001', 'event_date': '2025-01-02', 'halt_minutes': None},
            {'event_id': 'EV0099', 'type': 'halt', 'security_id': None, 'event_date': '2025-01-02', 'halt_minutes': 30},
        ], strings=['event_id', 'type', 'security_id'], dates=['event_date'])
        events['halt_minutes'] = events['halt_minutes'].astype('Int64')
        out = expected_bars(days, calendar, events)
        self.assertEqual(list(out.columns), ['run_id', 'security_id', 'trading_date', 'expected_bars'])
        self.assertEqual(out['expected_bars'].tolist(), [390, 345, 345, 390, 210])


class CompletenessTests(unittest.TestCase):
    def test_per_day_values_and_pooled_run_totals(self):
        expected = table([
            {'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'trading_date': '2025-01-02', 'expected_bars': 390},
            {'run_id': 'RUN-2025A', 'security_id': 'SEC007', 'trading_date': '2025-02-12', 'expected_bars': 345},
            {'run_id': 'RUN-2025B', 'security_id': 'SEC001', 'trading_date': '2025-01-02', 'expected_bars': 390},
        ], strings=['run_id', 'security_id'], dates=['trading_date'])
        daily = table([
            {'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'trading_date': '2025-01-02', 'bars': 388},
            {'run_id': 'RUN-2025A', 'security_id': 'SEC007', 'trading_date': '2025-02-12', 'bars': 345},
        ], strings=['run_id', 'security_id'], dates=['trading_date'])
        out = bar_completeness(daily, expected)
        days = out[out['scope'].eq('run, symbol, day')]
        self.assertEqual(days['numerator'].tolist(), [388, 345, 0])          # a day with no accepted bar is 0, not empty
        self.assertEqual(days['value'].tolist(), [388 / 390, 1.0, 0.0])
        # Run totals pool the bars: 733 / 735, not the mean of the two days' ratios
        self.assertEqual(by_scope(out), {'RUN-2025A': (733, 735, 733 / 735), 'RUN-2025B': (0, 390, 0.0), 'all': (733, 1125, 733 / 1125)})

    def test_accepted_bars_on_a_day_nobody_expected_stop(self):
        expected = table([{'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'trading_date': '2025-01-02', 'expected_bars': 390}],
                         strings=['run_id', 'security_id'], dates=['trading_date'])
        daily = table([{'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'trading_date': '2025-01-20', 'bars': 390}],
                      strings=['run_id', 'security_id'], dates=['trading_date'])
        with self.assertRaises(AssertionError):
            bar_completeness(daily, expected)


def payload(**fields):
    base = {'run_id': 'RUN-2025A', 'ticker': 'ARVT', 'ts': '2025-01-02 09:30:00', 'open': 10.0, 'high': 11.0, 'low': 9.0,
            'close': 10.5, 'volume': 100, 'received_at': '2025-01-02T14:31:00.000Z'}
    return json.dumps(dict(base, **fields))


class ReceivedBarsTests(unittest.TestCase):
    def test_every_row_of_the_bar_file_once_from_canonical_and_rejects(self):
        canonical = table([{'source_row': 2, 'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5},
                           {'source_row': 0, 'run_id': 'RUN-2025B', 'open': 20.0, 'high': 21.0, 'low': 19.0, 'close': 20.5}],
                          strings=['run_id'])
        rejects = table([
            {'source_file': 'bars_1m.parquet', 'source_row': 3, 'raw_payload': payload(high=9.0, low=11.0)},
            {'source_file': 'events.json', 'source_row': 0, 'raw_payload': '{"event_id": "EV0016"}'},
            {'source_file': 'bars_1m.parquet', 'source_row': 1, 'raw_payload': payload(run_id='RUN-TEST', close=None)},
        ], strings=['source_file', 'raw_payload'])
        out = received_bars(canonical, rejects)
        self.assertEqual(out['source_row'].tolist(), [0, 1, 2, 3])
        self.assertEqual(out['run_id'].tolist(), ['RUN-2025B', 'RUN-TEST', 'RUN-2025A', 'RUN-2025A'])
        self.assertEqual(out['rejected'].tolist(), [False, True, False, True])
        self.assertTrue(math.isnan(out['close'].iloc[1]))
        self.assertEqual(out[['high', 'low']].iloc[3].tolist(), [9.0, 11.0])

    def test_a_bar_row_missing_from_both_tables_stops(self):
        canonical = table([{'source_row': 0, 'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5}],
                          strings=['run_id'])
        rejects = table([{'source_file': 'bars_1m.parquet', 'source_row': 2, 'raw_payload': payload()}],
                        strings=['source_file', 'raw_payload'])
        with self.assertRaises(AssertionError):
            received_bars(canonical, rejects)


class RateTests(unittest.TestCase):
    def test_ohlc_validity_counts_only_bars_whose_four_prices_can_be_checked(self):
        bars = table([
            {'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'rejected': False},   # valid
            {'run_id': 'RUN-2025A', 'open': 10.0, 'high': 9.0, 'low': 11.0, 'close': 10.0, 'rejected': True},    # high below low
            {'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': None, 'rejected': True},    # not checked
            {'run_id': 'RUN-2025A', 'open': 0.0, 'high': 1.0, 'low': 0.0, 'close': 0.5, 'rejected': True},       # price not positive
            {'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 11.5, 'rejected': True},    # close above high
            {'run_id': 'RUN-2025B', 'open': 10.0, 'high': 10.0, 'low': 10.0, 'close': 10.0, 'rejected': True},   # flat and valid
            {'run_id': 'RUN-TEST', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': None, 'rejected': True},     # nothing checked
        ], strings=['run_id'])
        out = by_scope(ohlc_validity(bars))
        self.assertEqual(out['RUN-2025A'], (1, 4, 0.25))
        self.assertEqual(out['RUN-2025B'], (1, 1, 1.0))
        self.assertEqual(out['RUN-TEST'][:2], (0, 0))
        self.assertTrue(math.isnan(out['RUN-TEST'][2]))                      # nothing to divide by: empty, not 0 or 1
        self.assertEqual(out['all'], (2, 5, 0.4))

    def test_rejected_rate_over_every_received_bar(self):
        bars = table([{'run_id': r, 'rejected': j} for r, j in
                      [('RUN-2025A', False), ('RUN-2025A', True), ('RUN-2025A', False), ('RUN-TEST', True)]], strings=['run_id'])
        self.assertEqual(by_scope(rejected_rate(bars)),
                         {'RUN-2025A': (1, 3, 1 / 3), 'RUN-TEST': (1, 1, 1.0), 'all': (2, 4, 0.5)})

    def test_late_means_more_than_60_seconds_after_the_bar_ended(self):
        canonical = table([{'run_id': r, 'lateness_s': s} for r, s in
                           [('RUN-2025A', 60.0), ('RUN-2025A', 61.0), ('RUN-2025A', 0.0), ('RUN-2025B', 120.0)]], strings=['run_id'])
        self.assertEqual(by_scope(late_rate(canonical)),
                         {'RUN-2025A': (1, 3, 1 / 3), 'RUN-2025B': (1, 1, 1.0), 'all': (2, 4, 0.5)})

    def test_reconciliation_rate_divides_by_the_days_compared(self):
        reconciliation = table([
            {'run_id': 'RUN-2025A', 'status': 'matched', 'status_as_delivered': 'mismatched'},
            {'run_id': 'RUN-2025A', 'status': 'mismatched', 'status_as_delivered': 'mismatched'},
            {'run_id': 'RUN-2025A', 'status': 'missing_at_vendor', 'status_as_delivered': 'missing_at_vendor'},
            {'run_id': 'RUN-2025B', 'status': 'missing_in_ours', 'status_as_delivered': 'missing_in_ours'},
        ], strings=['run_id', 'status', 'status_as_delivered'])
        out = reconciliation_rates(reconciliation)
        main = by_scope(out[out['metric'].eq('reconciliation_rate')])
        self.assertEqual(main['RUN-2025A'], (1, 2, 0.5))
        self.assertEqual(main['RUN-2025B'][:2], (0, 0))
        self.assertTrue(math.isnan(main['RUN-2025B'][2]))
        self.assertEqual(main['all'], (1, 2, 0.5))
        self.assertEqual(by_scope(out[out['metric'].eq('reconciliation_rate_as_delivered')])['RUN-2025A'], (0, 2, 0.0))


class BuildMetricsTests(unittest.TestCase):
    def test_one_tidy_table_summaries_first_then_days_and_it_survives_csv(self):
        canonical = table([{'source_row': 0, 'run_id': 'RUN-2025A', 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5,
                            'lateness_s': 1.0}], strings=['run_id'])
        rejects = table([{'source_file': 'bars_1m.parquet', 'source_row': 1, 'raw_payload': payload(high=9.0, low=11.0)}],
                        strings=['source_file', 'raw_payload'])
        daily = table([{'run_id': 'RUN-2025A', 'security_id': 'SEC001', 'trading_date': '2025-01-02', 'bars': 1}],
                      strings=['run_id', 'security_id'], dates=['trading_date'])
        days = table([{'run_id': 'RUN-2025A', 'date': '2025-01-02', 'ticker': 'ARVT', 'security_id': 'SEC001'}],
                     strings=['run_id', 'ticker', 'security_id'], dates=['date'])
        calendar = table([{'date': '2025-01-02', 'session_minutes': 390}], dates=['date'])
        events = table([{'event_id': 'EV0001', 'type': 'earnings', 'security_id': 'SEC001', 'event_date': '2025-01-02',
                         'halt_minutes': None}], strings=['event_id', 'type', 'security_id'], dates=['event_date'])
        events['halt_minutes'] = events['halt_minutes'].astype('Int64')
        reconciliation = table([{'run_id': 'RUN-2025A', 'status': 'matched', 'status_as_delivered': 'matched'}],
                               strings=['run_id', 'status', 'status_as_delivered'])
        out = build_metrics(canonical, rejects, daily, reconciliation, days, calendar, events)
        self.assertEqual(list(out.columns), METRIC_COLUMNS)
        self.assertEqual(out['metric'].drop_duplicates().tolist(),
                         ['bar_completeness', 'ohlc_validity_rate', 'reconciliation_rate', 'reconciliation_rate_as_delivered',
                          'rejected_rate', 'late_rate'])
        self.assertEqual(out['scope'].tolist(), ['run', 'all'] * 6 + ['run, symbol, day'])
        self.assertEqual(out['value'].tolist()[:12], [1 / 390, 1 / 390, 0.5, 0.5, 1.0, 1.0, 1.0, 1.0, 0.5, 0.5, 0.0, 0.0])
        self.assertTrue(out['trading_date'].iloc[:12].isna().all())
        self.assertEqual(out.iloc[-1][['security_id', 'trading_date']].tolist(), ['SEC001', pd.Timestamp('2025-01-02')])
        with tempfile.TemporaryDirectory() as folder:
            write_verified_csv(out, Path(folder) / 'metrics.csv')            # asserts that it reads back identical
            self.assertIn('ohlc_validity_rate,all,,,,1,2,0.5', (Path(folder) / 'metrics.csv').read_text())


if __name__ == '__main__':
    unittest.main()
