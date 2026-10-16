import json
import unittest

import pandas as pd

from marketsim.cleaning import REJECT_REASONS, assign_reject_reason, build_rejects, flag_duplicates


def bars(rows):
    """A small bar table with every column T13 reads; each row overrides the clean defaults."""
    base = {'run_id': 'RUN-2025A', 'ticker': 'ARVT', 'ts': '2025-01-02 09:30:00',
            'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5, 'volume': 100,
            'flag_unknown_symbol': False, 'flag_unknown_run': False, 'flag_malformed_timestamp': False,
            'ts_problem': None, 'flag_outside_session': False, 'session_problem': None,
            'flag_invalid_ohlc': False, 'flag_invalid_numeric_range': False, 'flag_missing_required_field': False}
    frame = pd.DataFrame([dict(base, **row) for row in rows])
    frame['source_row'] = range(len(frame))
    frame['bar_start_utc'] = pd.to_datetime(frame['bar_start_utc'], utc=True)
    frame['received_at'] = pd.to_datetime(frame['received_at'], utc=True)
    for col in ['flag_unknown_symbol', 'flag_outside_session']:
        frame[col] = frame[col].astype('boolean')
    for col in ['ts_problem', 'session_problem']:
        frame[col] = frame[col].astype('string')
    return frame


class RejectTests(unittest.TestCase):
    def test_earliest_copy_is_kept_even_if_it_has_another_problem(self):
        frame = bars([
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:30Z'},
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:00Z', 'flag_invalid_ohlc': True},
            {'bar_start_utc': '2025-01-02T14:31:00Z', 'received_at': '2025-01-02T14:32:00Z'},
        ])
        out = assign_reject_reason(flag_duplicates(frame))
        pd.testing.assert_frame_equal(out[frame.columns], frame)
        self.assertEqual(out['reject_reason'].fillna('accepted').tolist(), ['DUPLICATE_BAR', 'INVALID_OHLC', 'accepted'])
        self.assertEqual(out.loc[0, 'duplicate_of_source_row'], 1)
        self.assertEqual(out.loc[0, 'reject_detail'], 'copy of source_row 1, which arrived first')

    def test_tie_keeps_the_earlier_row_and_bad_times_never_count_as_copies(self):
        frame = bars([
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:00Z'},
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:00Z'},
            {'bar_start_utc': None, 'received_at': '2025-01-02T14:31:00Z', 'flag_malformed_timestamp': True,
             'ts_problem': 'unreadable text', 'flag_unknown_symbol': None, 'flag_outside_session': None},
            {'bar_start_utc': None, 'received_at': '2025-01-02T14:31:00Z', 'flag_malformed_timestamp': True,
             'ts_problem': 'unreadable text', 'flag_unknown_symbol': None, 'flag_outside_session': None},
        ])
        out = assign_reject_reason(flag_duplicates(frame))
        self.assertEqual(out['reject_reason'].fillna('accepted').tolist(),
                         ['accepted', 'DUPLICATE_BAR', 'MALFORMED_TIMESTAMP', 'MALFORMED_TIMESTAMP'])
        self.assertTrue(pd.isna(out.loc[2, 'flag_duplicate']))

    def test_first_reason_in_section_4_order_wins(self):
        frame = bars([
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:00Z',
             'flag_unknown_symbol': True, 'flag_unknown_run': True, 'flag_outside_session': True, 'session_problem': 'closed day'},
            {'bar_start_utc': '2025-01-02T14:31:00Z', 'received_at': '2025-01-02T14:32:00Z',
             'flag_outside_session': True, 'session_problem': 'closed day', 'flag_invalid_numeric_range': True, 'volume': -5},
            {'bar_start_utc': '2025-01-02T14:32:00Z', 'received_at': '2025-01-02T14:33:00Z',
             'flag_missing_required_field': True, 'close': None},
        ])
        out = assign_reject_reason(flag_duplicates(frame))
        self.assertEqual(out['reject_reason'].tolist(), ['UNKNOWN_SYMBOL', 'OUTSIDE_SESSION', 'MISSING_REQUIRED_FIELD'])
        self.assertEqual(out['reject_detail'].tolist(),
                         ['ticker ARVT matches no company on that date', 'closed day', 'empty: close'])
        self.assertEqual(REJECT_REASONS[:3], ['DUPLICATE_BAR', 'UNKNOWN_SYMBOL', 'UNKNOWN_RUN'])

    def test_rejects_table_points_back_to_the_source(self):
        frame = assign_reject_reason(flag_duplicates(bars([
            {'bar_start_utc': '2025-01-02T14:30:00Z', 'received_at': '2025-01-02T14:31:00Z'},
            {'bar_start_utc': '2025-01-02T14:31:00Z', 'received_at': '2025-01-02T14:32:00Z',
             'flag_invalid_numeric_range': True, 'volume': -5},
        ])))
        events = pd.DataFrame({'source_index': [0, 1], 'ticker_as_traded': pd.array(['ARVT', 'CELK'], dtype='string'),
                               'flag_unknown_symbol': pd.array([False, True], dtype='boolean')})
        raw_events = ['{"event_id": "EV1"}', '{"event_id": "EV2"}']
        out = build_rejects(frame, events, raw_events)
        self.assertEqual(out['source_file'].tolist(), ['bars_1m.parquet', 'events.json'])
        self.assertEqual(out['source_row'].tolist(), [1, 1])
        self.assertEqual(out['reject_reason'].tolist(), ['INVALID_NUMERIC_RANGE', 'UNKNOWN_SYMBOL'])
        self.assertEqual(json.loads(out.loc[0, 'raw_payload'])['volume'], -5)
        self.assertEqual(out.loc[1, 'raw_payload'], '{"event_id": "EV2"}')


if __name__ == '__main__':
    unittest.main()
