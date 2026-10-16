import unittest

import numpy as np
import pandas as pd

from marketsim.cleaning import add_split_adjustment


def events(rows):
    """A small event table with the columns T14 reads."""
    base = {'event_id': 'EV1', 'type': 'split', 'ticker_as_traded': 'JORV', 'security_id': 'SEC010',
            'event_date': '2025-04-01', 'split_ratio': 2.0, 'flag_unknown_symbol': False}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    frame['event_date'] = pd.to_datetime(frame['event_date'])
    frame['flag_unknown_symbol'] = frame['flag_unknown_symbol'].astype('boolean')
    return frame


def bars(rows):
    """A small bar table with the columns T14 reads."""
    frame = pd.DataFrame(rows)
    frame['security_id'] = frame['security_id'].astype('string')
    frame['trading_date'] = pd.to_datetime(frame['trading_date'])
    return frame


class AdjustmentTests(unittest.TestCase):
    def test_bars_before_the_split_day_are_halved_and_raw_prices_stay(self):
        frame = bars([
            {'security_id': 'SEC010', 'trading_date': '2025-03-31', 'close': 386.0},
            {'security_id': 'SEC010', 'trading_date': '2025-04-01', 'close': 193.0},
            {'security_id': 'SEC001', 'trading_date': '2025-03-31', 'close': 50.0},
            {'security_id': 'INDEX', 'trading_date': '2025-03-31', 'close': 1000.0},
        ])
        out = add_split_adjustment(frame, events([{}]))
        pd.testing.assert_frame_equal(out[frame.columns], frame)
        self.assertEqual(out['adj_factor'].tolist(), [0.5, 1.0, 1.0, 1.0])
        self.assertEqual(out['adj_close'].tolist(), [193.0, 193.0, 50.0, 1000.0])

    def test_unknown_company_or_date_has_no_factor(self):
        frame = bars([
            {'security_id': None, 'trading_date': '2025-03-31', 'close': 10.0},
            {'security_id': 'SEC010', 'trading_date': None, 'close': 10.0},
            {'security_id': 'SEC010', 'trading_date': '2025-03-31', 'close': np.nan},
        ])
        out = add_split_adjustment(frame, events([{}]))
        self.assertTrue(out['adj_factor'].iloc[:2].isna().all())
        self.assertEqual(out['adj_factor'].iloc[2], 0.5)
        self.assertTrue(out['adj_close'].isna().all())

    def test_two_splits_multiply_and_unlisted_or_other_events_are_ignored(self):
        frame = bars([
            {'security_id': 'SEC010', 'trading_date': '2025-01-02', 'close': 600.0},
            {'security_id': 'SEC010', 'trading_date': '2025-03-03', 'close': 200.0},
            {'security_id': 'SEC010', 'trading_date': '2025-05-01', 'close': 100.0},
        ])
        out = add_split_adjustment(frame, events([
            {'event_date': '2025-02-03', 'split_ratio': 3.0},
            {'event_id': 'EV2', 'event_date': '2025-04-01', 'split_ratio': 2.0},
            {'event_id': 'EV3', 'event_date': '2025-04-15', 'flag_unknown_symbol': True, 'security_id': None},
            {'event_id': 'EV4', 'type': 'earnings', 'event_date': '2025-04-20', 'split_ratio': np.nan},
        ]))
        np.testing.assert_allclose(out['adj_factor'], [1 / 6, 0.5, 1.0])
        np.testing.assert_allclose(out['adj_close'], [100.0, 100.0, 100.0])


if __name__ == '__main__':
    unittest.main()
