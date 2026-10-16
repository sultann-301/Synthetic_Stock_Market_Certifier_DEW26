import unittest
from pathlib import Path

import pandas as pd

from marketsim import cleaning as c


class SymbolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = Path(__file__).resolve().parents[1] / 'data/raw'
        cls.symbols = c.clean_symbols(c.read_symbols(raw / 'symbols.csv'))
        cls.history = c.clean_symbol_history(c.read_symbol_history(raw / 'symbol_history.csv'))
        cls.runs = c.clean_sim_runs(c.read_sim_runs(raw / 'sim_runs.json'))
        cls.versions = c.build_symbol_versions(cls.symbols, cls.history, cls.runs)

    def resolve(self, tickers, dates):
        frame = pd.DataFrame({'ticker': tickers, 'trading_date': pd.to_datetime(dates),
                              'run_id': 'RUN-2025A'}, index=range(100, 100 + len(tickers)))
        out = c.resolve_bars(frame, self.versions, self.runs)
        pd.testing.assert_frame_equal(out[frame.columns], frame)
        return out

    def test_rename_listing_delisting_boundaries(self):
        out = self.resolve(['ORBT', 'ORBT', 'ORBX', 'ORBX', 'CELK', 'CELK', 'YARL', 'YARL', 'DOVV', 'DOVV'],
                           ['2025-03-16', '2025-03-17', '2025-03-16', '2025-03-17',
                            '2025-03-02', '2025-03-03', '2025-04-29', '2025-04-30', '2025-05-11', '2025-05-12'])
        self.assertEqual(out['security_id'].fillna('?').tolist(),
                         ['SEC017', '?', '?', 'SEC017', '?', 'SEC029', 'SEC025', '?', '?', 'SEC030'])

    def test_dated_sector_and_shares(self):
        out = self.resolve(['VALX', 'VALX', 'JORV', 'JORV'],
                           ['2025-04-30', '2025-05-01', '2025-03-31', '2025-04-01'])
        self.assertEqual(out['sector'].iloc[:2].tolist(), ['Energy', 'Technology'])
        self.assertEqual(out['shares_outstanding'].iloc[2:].tolist(), [207000000, 414000000])

    def test_index_unknowns_missing_dates_and_duplicates(self):
        frame = pd.DataFrame({'ticker': ['INDEX', 'ZZZT', 'ARVT', 'ARVT', 'ARVT'],
            'trading_date': pd.to_datetime(['2025-01-02', '2025-01-02', None, '2025-01-02', '2025-01-02']),
            'run_id': ['RUN-2025A', 'RUN-2025A', 'RUN-TEST', 'RUN-TEST', 'RUN-2025A']})
        out = c.resolve_bars(frame, self.versions, self.runs)
        pd.testing.assert_frame_equal(out[frame.columns], frame)
        self.assertEqual(out.loc[0, 'security_id'], 'INDEX')
        self.assertTrue(out.loc[0, 'is_index'])
        self.assertTrue(out.loc[1, 'flag_unknown_symbol'])
        self.assertTrue(pd.isna(out.loc[2, 'flag_unknown_symbol']))
        self.assertTrue(out.loc[2, 'flag_unknown_run'])
        self.assertEqual(out.loc[3, 'security_id'], 'SEC001')
        self.assertTrue(out.loc[3, 'flag_unknown_run'])

    def test_ambiguous_versions_fail(self):
        versions = pd.concat([self.versions, self.versions[self.versions['ticker'].eq('ARVT')]])
        frame = pd.DataFrame({'ticker': ['ARVT'], 'date': pd.to_datetime(['2025-01-02'])})
        with self.assertRaisesRegex(AssertionError, 'more than one company'):
            c.resolve_symbols(frame, versions, 'ticker', 'date')

    def test_inconsistent_history_chain_fails(self):
        extra = pd.DataFrame([{'security_id': 'SEC017', 'change_type': 'ticker',
            'old_value': 'WRONG', 'new_value': 'NEW', 'effective_date': pd.Timestamp('2025-04-01')}])
        with self.assertRaisesRegex(AssertionError, 'previous value'):
            c.build_symbol_versions(self.symbols, pd.concat([self.history, extra]), self.runs)


if __name__ == '__main__':
    unittest.main()
