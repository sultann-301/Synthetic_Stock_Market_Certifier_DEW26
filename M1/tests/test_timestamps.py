import unittest

import pandas as pd

from marketsim.cleaning import add_bar_clock, classify_ts, parse_bar_times


class TimestampTests(unittest.TestCase):
    def test_late_records_are_not_malformed(self):
        starts = pd.Series(['2025-03-10T13:30:00Z'] * 4)
        receipts = pd.to_datetime(pd.Series([
            '2025-03-10T13:32:00Z', '2025-03-10T13:32:01Z',
            '2025-03-10T15:31:00Z', '2025-03-11T13:31:00Z']), utc=True)
        parsed = parse_bar_times(starts, classify_ts(starts), receipts, 'America/New_York')
        self.assertTrue(parsed['ts_problem'].isna().all())
        calendar = pd.DataFrame({
            'date': pd.to_datetime(['2025-03-10']), 'is_trading_day': [True],
            'timezone': ['America/New_York'], 'session_open': pd.to_timedelta(['09:30:00'])})
        timed = add_bar_clock(parsed.assign(received_at=receipts), calendar)
        self.assertEqual(timed['lateness_s'].tolist(), [60, 61, 7200, 86400])
        self.assertEqual(timed['flag_late'].tolist(), [False, True, True, True])

    def test_bad_times_and_known_placeholder_stay_invalid(self):
        starts = pd.Series(['not-a-time', '2025-02-30 10:00:00',
                            '2025-03-10T13:30:01Z', '2025-03-10T13:30:00Z',
                            '31/03/2025 10:15'])
        receipts = pd.to_datetime(pd.Series(['2025-03-10T13:30:30Z'] * 4 + ['2025-03-31T14:16:01Z']), utc=True)
        parsed = parse_bar_times(starts, classify_ts(starts), receipts, 'America/New_York')
        self.assertTrue(parsed['bar_start_utc'].isna().all())
        self.assertEqual(parsed['ts_problem'].tolist(), ['unreadable text', 'date or time does not exist',
                         'not a whole minute', 'receipt precedes bar end', 'known placeholder timestamp'])

    def test_valid_march_31_time_is_not_rejected(self):
        starts = pd.Series(['2025-03-31 10:15:00', '2025-03-31T14:15:00Z'])
        receipts = pd.to_datetime(pd.Series(['2025-03-31T14:16:01Z'] * 2), utc=True)
        parsed = parse_bar_times(starts, classify_ts(starts), receipts, 'America/New_York')
        self.assertTrue(parsed['ts_problem'].isna().all())
        self.assertEqual(parsed['bar_start_utc'].nunique(), 1)


if __name__ == '__main__':
    unittest.main()
