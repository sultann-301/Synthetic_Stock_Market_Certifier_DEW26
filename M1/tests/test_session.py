import unittest

import pandas as pd

from marketsim.cleaning import flag_session


class SessionTests(unittest.TestCase):
    calendar = pd.DataFrame({
        'date': pd.to_datetime(['2025-04-16', '2025-04-17', '2025-04-18']),
        'is_trading_day': [True, True, False],
        'session_minutes': [390, 210, 0],
    })

    def check(self, dates, minutes):
        bars = pd.DataFrame({'trading_date': pd.to_datetime(dates),
                             'minute_of_session': pd.array(minutes, dtype='Int64')}, index=range(10, 10 + len(dates)))
        out = flag_session(bars, self.calendar)
        pd.testing.assert_frame_equal(out[bars.columns], bars)
        return out

    def test_normal_day_edges(self):
        # 09:29, 09:30, 15:59 and 16:00 on a normal 390-minute day
        out = self.check(['2025-04-16'] * 4, [-1, 0, 389, 390])
        self.assertEqual(out['session_problem'].fillna('inside').tolist(),
                         ['before the open', 'inside', 'inside', 'at or after the close'])
        self.assertEqual(out['flag_outside_session'].tolist(), [True, False, False, True])

    def test_early_close_uses_its_own_close(self):
        # 12:59 is the last bar of the 13:00 early close; 13:00 and 15:59 are after it
        out = self.check(['2025-04-17'] * 3, [209, 210, 389])
        self.assertEqual(out['flag_outside_session'].tolist(), [False, True, True])

    def test_closed_unknown_and_missing_dates(self):
        out = self.check(['2025-04-18', '2025-04-19', None], [None, None, None])
        self.assertEqual(out.loc[10, 'session_problem'], 'closed day')
        self.assertEqual(out.loc[11, 'session_problem'], 'date not in calendar')
        self.assertTrue(out.loc[10, 'flag_outside_session'] and out.loc[11, 'flag_outside_session'])
        self.assertTrue(pd.isna(out.loc[12, 'flag_outside_session']))
        self.assertTrue(pd.isna(out.loc[12, 'session_problem']))


if __name__ == '__main__':
    unittest.main()
