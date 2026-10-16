import hashlib
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from marketsim.cleaning import CANONICAL_COLUMNS, build_canonical_bars, write_canonical_bars


def bars(rows):
    """A small bar table with every column T15 reads; each row overrides the clean defaults."""
    base = {'run_id': 'RUN-2025A', 'ticker': 'ARVT', 'security_id': 'SEC001', 'bar_start_utc': '2025-01-02T14:30:00Z',
            'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 100, 'adj_factor': 1.0,
            'received_at': '2025-01-02T14:31:01Z', 'flag_late': False, 'flag_duplicate': False,
            'duplicate_of_source_row': None, 'reject_reason': None}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    frame['source_row'] = range(len(frame))
    for column in ['run_id', 'ticker']:
        frame[column] = frame[column].astype('category')
    for column in ['security_id', 'reject_reason']:
        frame[column] = frame[column].astype('string')
    frame['bar_start_utc'] = pd.to_datetime(frame['bar_start_utc'], utc=True)
    frame['received_at'] = pd.to_datetime(frame['received_at'], utc=True)
    frame['bar_start_local'] = frame['bar_start_utc'].dt.tz_convert('America/New_York')
    frame['trading_date'] = frame['bar_start_local'].dt.tz_localize(None).dt.normalize()
    frame['minute_of_session'] = ((frame['bar_start_local'].dt.hour - 9) * 60 + frame['bar_start_local'].dt.minute - 30).astype('Int64')
    frame['lateness_s'] = (frame['received_at'] - frame['bar_start_utc']).dt.total_seconds() - 60
    frame['adj_close'] = frame['close'] * frame['adj_factor']
    frame['duplicate_of_source_row'] = frame['duplicate_of_source_row'].astype('Int64')
    for column in ['flag_late', 'flag_duplicate']:
        frame[column] = frame[column].astype('boolean')
    return frame


class CanonicalTests(unittest.TestCase):
    def test_shape_order_id_and_quality_flags(self):
        frame = bars([
            {'bar_start_utc': '2025-01-02T14:31:00Z', 'received_at': '2025-01-02T14:34:00Z', 'flag_late': True},
            {'security_id': 'INDEX', 'ticker': 'INDEX'},
            {},                                                                       # kept; re-sent unchanged
            {'received_at': '2025-01-02T14:40:00Z', 'flag_duplicate': True, 'duplicate_of_source_row': 2,
             'reject_reason': 'DUPLICATE_BAR'},
            {'bar_start_utc': '2025-01-02T14:32:00Z'},                                # kept; re-sent changed
            {'bar_start_utc': '2025-01-02T14:32:00Z', 'received_at': '2025-01-02T14:40:00Z', 'close': 10.4,
             'flag_duplicate': True, 'duplicate_of_source_row': 4, 'reject_reason': 'DUPLICATE_BAR'},
            {'bar_start_utc': '2025-01-02T14:33:00Z', 'reject_reason': 'INVALID_OHLC'},
        ])
        out = build_canonical_bars(frame)
        self.assertEqual(list(out.columns), CANONICAL_COLUMNS)
        self.assertEqual(out['source_row'].tolist(), [1, 2, 0, 4])                  # sorted by run, company, minute
        self.assertEqual(out['bar_id'].tolist()[:2], ['RUN-2025A|INDEX|2025-01-02T14:30:00Z',
                                                      'RUN-2025A|SEC001|2025-01-02T14:30:00Z'])
        self.assertEqual(out['quality_flags'].tolist(), ['', 'RESENT', 'LATE', 'RESENT|RESENT_CHANGED'])
        self.assertEqual(out['ticker_as_traded'].tolist(), ['INDEX', 'ARVT', 'ARVT', 'ARVT'])
        self.assertEqual(out['minute_of_session'].tolist(), [0, 0, 1, 2])
        self.assertFalse(out.isna().any().any())

    def test_one_file_per_run_identical_on_rerun(self):
        out = build_canonical_bars(bars([{}, {'run_id': 'RUN-2025B'}, {'run_id': 'RUN-2025C', 'security_id': 'INDEX'}]))
        with tempfile.TemporaryDirectory() as folder:
            first = write_canonical_bars(out, Path(folder) / 'one')
            second = write_canonical_bars(out, Path(folder) / 'two')
            self.assertEqual([path.name for path in first], ['RUN-2025A.parquet', 'RUN-2025B.parquet', 'RUN-2025C.parquet'])
            for a, b in zip(first, second):
                self.assertEqual(hashlib.sha256(a.read_bytes()).digest(), hashlib.sha256(b.read_bytes()).digest())
            pd.testing.assert_frame_equal(pd.read_parquet(Path(folder) / 'one'), out)


if __name__ == '__main__':
    unittest.main()
