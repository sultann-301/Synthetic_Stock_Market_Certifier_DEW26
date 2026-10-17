"""Small cases for the per-file rules of T2 (calendar), T6 (events), T8 (bar values) and T9 (vendor, expected days)."""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from marketsim import cleaning as c


def text_frame(rows, columns):
    """A frame of text values, as the readers return them (keep_default_na=False, so empty is '')."""
    return pd.DataFrame(rows, columns=columns).astype('string')


class RawFileTests(unittest.TestCase):
    def test_a_changed_file_no_longer_matches_its_checksum(self):
        with tempfile.TemporaryDirectory() as folder:
            raw = Path(folder)
            (raw / 'a.csv').write_bytes(b'x,y\n1,2\n')
            (raw / 'SHA256SUMS').write_text(hashlib.sha256(b'x,y\n1,2\n').hexdigest() + ' *a.csv\n')
            self.assertTrue(c.check_raw_files(raw)['unchanged'].all())
            (raw / 'a.csv').write_bytes(b'x,y\n1,3\n')
            self.assertFalse(c.check_raw_files(raw)['unchanged'].any())


class CalendarTests(unittest.TestCase):
    def test_session_minutes_for_full_early_and_closed_days(self):
        out = c.clean_calendar(text_frame([
            ['2025-04-16', 'true', '09:30', '16:00', 'America/New_York', ''],
            ['2025-04-17', 'true', '09:30', '13:00', 'America/New_York', 'Early close'],
            ['2025-04-18', 'false', '', '', 'America/New_York', 'Exchange holiday'],
        ], c.CALENDAR_COLUMNS))
        self.assertEqual(out['session_minutes'].tolist(), [390, 210, 0])
        self.assertEqual(out['is_trading_day'].tolist(), [True, True, False])
        self.assertTrue(pd.isna(out.loc[2, 'session_open']) and pd.isna(out.loc[0, 'note']))

    def test_an_unknown_trading_flag_stops_the_cleaning(self):
        with self.assertRaises(AssertionError):
            c.clean_calendar(text_frame([['2025-04-16', 'yes', '09:30', '16:00', 'America/New_York', '']],
                                        c.CALENDAR_COLUMNS))


class EventTests(unittest.TestCase):
    def read(self, events):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'events.json'
            path.write_text(json.dumps({'exchange': 'MarketSim', 'events': events}), encoding='utf-8')
            return c.read_events(path)

    def test_flatten_type_each_detail_and_keep_the_local_date(self):
        out = c.clean_events(self.read([
            {'event_id': 'E1', 'type': 'split', 'security': {'ticker': ' jorv '}, 'time': '2025-04-01T09:30:00-04:00',
             'details': {'ratio': '3:2'}},
            {'event_id': 'E2', 'type': 'halt', 'security': {'ticker': 'GALR'}, 'time': '2025-02-12T11:00:00-05:00',
             'details': {'duration_minutes': 45}},
            {'event_id': 'E3', 'type': 'earnings', 'security': {'ticker': 'ARVT'}, 'time': '2025-03-31T20:30:00-04:00',
             'details': {'session': 'post_close'}},
        ]))
        self.assertEqual(out['ticker_as_traded'].tolist(), ['JORV', 'GALR', 'ARVT'])
        self.assertEqual(out['split_ratio'].iloc[0], 1.5)
        self.assertEqual(out['halt_minutes'].iloc[1], 45)
        self.assertEqual(out['earnings_session'].iloc[2], 'post_close')
        self.assertEqual(out['event_date'].iloc[2], pd.Timestamp('2025-03-31'))        # the exchange's date, not UTC's
        self.assertEqual(out['event_time_utc'].iloc[2], pd.Timestamp('2025-04-01T00:30:00Z'))

    def test_a_detail_on_the_wrong_type_stops_the_cleaning(self):
        raw = self.read([
            {'event_id': 'E1', 'type': 'halt', 'security': {'ticker': 'GALR'}, 'time': '2025-02-12T11:00:00-05:00',
             'details': {'ratio': '2:1'}},                                                # a split's detail on a halt
            {'event_id': 'E2', 'type': 'split', 'security': {'ticker': 'JORV'}, 'time': '2025-04-01T09:30:00-04:00',
             'details': {'ratio': '2:1'}},
            {'event_id': 'E3', 'type': 'earnings', 'security': {'ticker': 'ARVT'}, 'time': '2025-01-10T09:30:00-05:00',
             'details': {'session': 'pre_open'}},
            {'event_id': 'E4', 'type': 'halt', 'security': {'ticker': 'GALR'}, 'time': '2025-02-13T11:00:00-05:00',
             'details': {'duration_minutes': 10}},
        ])
        with self.assertRaises(AssertionError):
            c.clean_events(raw)

    def test_unlisted_company_on_the_event_date(self):
        symbols = pd.DataFrame({'security_id': ['S1', 'S2'], 'ticker': ['NEWC', 'NEWT'],
                                'listing_date': pd.to_datetime(['2025-03-03', '2019-01-02']),
                                'delisting_date': pd.to_datetime([None, '2025-04-30'])})
        history = pd.DataFrame({'security_id': ['S2'], 'change_type': ['ticker'], 'old_value': ['OLDT'],
                                'new_value': ['NEWT'], 'effective_date': pd.to_datetime(['2025-03-17'])})
        events = pd.DataFrame({'ticker_as_traded': ['NEWC', 'NEWC', 'NEWT', 'NEWT', 'OLDT'],
                               'event_date': pd.to_datetime(['2025-03-02', '2025-03-03', '2025-04-29', '2025-04-30',
                                                             '2025-01-10'])})
        out = c.flag_unlisted_events(events, symbols, history)
        self.assertEqual(out['candidate_reject'].fillna('listed').tolist(),
                         ['UNKNOWN_SYMBOL', 'listed', 'listed', 'UNKNOWN_SYMBOL', 'listed'])


class BarValueTests(unittest.TestCase):
    def test_each_value_rule(self):
        bars = pd.DataFrame({
            'run_id': ['RUN-2025A'] * 8, 'ticker': ['ARVT'] * 7 + [' '], 'ts': ['2025-01-02 09:30:00'] * 8,
            'open': [10.0, 10.0, 12.0, 10.0, 10.0, 0.0, 10.0, 10.0],
            'high': [11.0, 9.0, 11.0, 11.0, 11.0, 11.0, 11.0, 11.0],
            'low': [9.0, 9.5, 9.0, 9.0, 9.0, 0.0, 9.0, 9.0],
            'close': [10.5, 9.5, 10.5, 8.0, np.nan, 10.5, 10.5, 10.5],
            'volume': [100, 100, 100, 100, 100, 100, -5, 100],
            'received_at': pd.Timestamp('2025-01-02T14:31:01Z'),
        })
        # 0 clean, 1 high below low, 2 open above high, 3 close below low, 4 close missing,
        # 5 a price of 0, 6 negative volume, 7 blank ticker
        out = c.value_flags(bars)
        self.assertEqual(out['flag_invalid_ohlc'].tolist(), [False, True, True, True, False, False, False, False])
        self.assertEqual(out['flag_invalid_numeric_range'].tolist(), [False, False, False, False, False, True, True, False])
        self.assertEqual(out['flag_missing_required_field'].tolist(), [False, False, False, False, True, False, False, True])


class VendorTests(unittest.TestCase):
    def test_types_upper_case_and_issue_precedence(self):
        out = c.clean_vendor(text_frame([
            ['RUN-2025A', '2025-01-02', 'arvt', '10', '11', '9', '10.5', '100'],
            ['RUN-2025A', '2025-01-02', 'BELX', '10', '9', '9.5', '9.5', '100'],          # high below the body
            ['RUN-2025A', '2025-01-02', 'CELK', '10', '11', '9', '10.5', '-1'],           # negative volume
            ['RUN-2025A', '2025-01-02', 'DOVV', '10', '9', '9.5', '9.5', '-1'],           # both: OHLC ranks first (§4)
        ], c.VENDOR_COLUMNS))
        self.assertEqual(out['ticker_as_traded'].tolist(), ['ARVT', 'BELX', 'CELK', 'DOVV'])
        self.assertEqual(out['vendor_issue'].fillna('').tolist(), ['', 'INVALID_OHLC', 'INVALID_NUMERIC_RANGE', 'INVALID_OHLC'])
        self.assertEqual(str(out['volume'].dtype), 'int64')

    def test_a_repeated_key_or_an_empty_field_stops_the_cleaning(self):
        row = ['RUN-2025A', '2025-01-02', 'ARVT', '10', '11', '9', '10.5', '100']
        with self.assertRaises(AssertionError):
            c.clean_vendor(text_frame([row, [*row[:2], 'arvt', *row[3:]]], c.VENDOR_COLUMNS))
        with self.assertRaises(AssertionError):
            c.clean_vendor(text_frame([[*row[:7], '']], c.VENDOR_COLUMNS))


class ExpectedDayTests(unittest.TestCase):
    def test_listing_window_holidays_renames_and_the_index(self):
        calendar = pd.DataFrame({'date': pd.to_datetime(['2025-03-14', '2025-03-17', '2025-03-18', '2025-03-19']),
                                 'is_trading_day': [True, True, False, True]})
        symbols = pd.DataFrame({'security_id': ['S1', 'S2'], 'ticker': ['NEWT', 'LATE'],
                                'listing_date': pd.to_datetime(['2019-01-02', '2025-03-17']),
                                'delisting_date': pd.to_datetime(['2025-03-19', None])})
        history = pd.DataFrame({'security_id': ['S1'], 'change_type': ['ticker'], 'old_value': ['OLDT'],
                                'new_value': ['NEWT'], 'effective_date': pd.to_datetime(['2025-03-17'])})
        runs = pd.DataFrame({'run_id': ['RUN-X'], 'window_start': pd.to_datetime(['2025-03-14']),
                             'window_end': pd.to_datetime(['2025-03-19']), 'index_ticker': ['INDEX']})
        out = c.expected_company_days(calendar, symbols, history, runs)
        got = sorted((str(d.date()), t) for d, t in zip(out['date'], out['ticker']))
        self.assertEqual(got, [('2025-03-14', 'INDEX'), ('2025-03-14', 'OLDT'),        # old ticker before the rename
                               ('2025-03-17', 'INDEX'), ('2025-03-17', 'LATE'), ('2025-03-17', 'NEWT'),
                               ('2025-03-19', 'INDEX'), ('2025-03-19', 'LATE')])       # 18th closed; S1 delisted 19th


if __name__ == '__main__':
    unittest.main()
