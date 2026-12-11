"""market.py against M2's stored analyses: unfiltered, each recomputation must give M2's numbers.

Needs the M3 warehouse (127.0.0.1:5436, or MARKETSIM_POSTGRES_URL). From M3/:

    .venv/Scripts/python -m unittest discover -s streamlit/tests -v
"""
import os
import sys
import unittest
from pathlib import Path

import pandas as pd
import sqlalchemy as sa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import market  # noqa: E402

URL = os.environ.get("MARKETSIM_POSTGRES_URL", "postgresql+psycopg://marketsim:marketsim@127.0.0.1:5436/marketsim")


def read(sql: str, **params) -> pd.DataFrame:
    with ENGINE.connect() as connection:
        return pd.read_sql(sa.text(sql), connection, params=params)


def dated(frame: pd.DataFrame, *columns: str) -> pd.DataFrame:
    for column in columns:
        frame[column] = pd.to_datetime(frame[column])
    return frame


ENGINE = sa.create_engine(URL, connect_args={"options": "-c default_transaction_read_only=on"})


class MatchesM2(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.daily = dated(read("""
            SELECT o.run_id, o.security_id, o.is_index, o.trading_date, o.log_return, o.abs_log_return,
                   d.trading_day_number
            FROM analytics.daily_ohlcv o JOIN dw.dim_date d ON d.date = o.trading_date"""), "trading_date")
        cls.index = cls.daily[cls.daily["is_index"]]
        cls.scorecard = read("SELECT run_id, stylized_fact, value, observations FROM analytics.certification_scorecard")
        cls.regimes = dated(read("SELECT run_id, trading_date, regime FROM dw.regime_ours"), "trading_date")

    @classmethod
    def tearDownClass(cls):
        ENGINE.dispose()

    def scored(self, fact: str) -> pd.Series:
        return self.scorecard[self.scorecard["stylized_fact"] == fact].set_index("run_id")["value"]

    def test_fat_tails_is_the_scorecards_kurtosis(self):
        ours = self.index.groupby("run_id")["log_return"].apply(market.excess_kurtosis)
        pd.testing.assert_series_equal(ours.sort_index(), self.scored("fat_tails").sort_index(),
                                       check_names=False, rtol=1e-9)

    def test_leverage_is_the_scorecards_correlation(self):
        moves = market.next_day_moves(self.index)
        ours = pd.Series({run: market.correlation(d["log_return"], d["next_abs_return"])
                          for run, d in moves.groupby("run_id")})
        pd.testing.assert_series_equal(ours.sort_index(), self.scored("leverage_effect").sort_index(),
                                       check_names=False, rtol=1e-9)

    def test_volatility_memory_matches_a5(self):
        stored = read("SELECT run_id, security_id, lag, pairs, autocorrelation FROM analytics.volatility_memory")
        ours = market.volatility_memory(self.daily)
        both = stored.merge(ours, on=["run_id", "security_id", "lag"], suffixes=("_m2", "_ours"))
        self.assertEqual(len(both), len(stored))
        self.assertTrue((both["pairs_m2"] == both["pairs_ours"]).all())
        self.assertLess((both["autocorrelation_m2"] - both["autocorrelation_ours"]).abs().max(), 1e-9)

    def test_sector_correlation_matches_s3(self):
        versions = dated(read("SELECT security_id, valid_from, valid_to, sector FROM dw.symbol_version"),
                         "valid_from", "valid_to")
        companies = market.sector_on_day(self.daily[~self.daily["is_index"]], versions)
        companies = companies.merge(self.regimes, on=["run_id", "trading_date"])
        ours = market.sector_correlation(companies)
        stored = read("SELECT run_id, regime, relation, pairs, mean_correlation FROM analytics.sector_correlation")
        both = stored.merge(ours, on=["run_id", "regime", "relation"], suffixes=("_m2", "_ours"))
        self.assertEqual(len(both), len(stored))
        self.assertTrue((both["pairs_m2"] == both["pairs_ours"]).all())
        self.assertLess((both["mean_correlation_m2"] - both["mean_correlation_ours"]).abs().max(), 1e-9)

    def test_intraday_sql_matches_a4(self):
        ours = read(market.intraday_sql("b.run_id = :run"), run="RUN-2025C")
        stored = read("SELECT * FROM analytics.intraday_profile WHERE run_id = 'RUN-2025C'")
        both = stored.merge(ours, on=["run_id", "minute_of_session"], suffixes=("_m2", "_ours"))
        self.assertEqual(len(both), len(stored))
        for column in ("company_mean_abs_return", "index_mean_abs_return", "company_mean_volume"):
            diff = (both[f"{column}_m2"] - both[f"{column}_ours"]).abs().max()
            self.assertLess(diff, 1e-9, column)

    def test_regime_spans_cover_every_labelled_day(self):
        spans = market.regime_spans(self.regimes)
        for row in self.regimes.sample(50, random_state=1).itertuples():
            hit = spans[(spans["run_id"] == row.run_id) & (spans["start"] <= row.trading_date)
                        & (spans["end"] > row.trading_date)]
            self.assertEqual(list(hit["regime"]), [row.regime])


if __name__ == "__main__":
    unittest.main()
