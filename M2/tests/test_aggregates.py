"""T10: the aggregates, rebuilt in SQL from the facts.

They read the warehouse the pipeline loaded (T8, T9), so run the pipeline first; without the facts, or
without PostgreSQL, the tests are skipped. Rebuilding the aggregates is their intended state, so it is
committed; the one deliberate change (a regime label) happens in a transaction that is rolled back.
Several values are computed a second, independent way in pandas and compared with the SQL ones.
"""
import unittest

import numpy as np
import pandas as pd

from marketsim_m2 import warehouse
from marketsim_m2.warehouse import aggregates, load

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_aggregates`
    from tests.test_services import needs

M1_VALUES = {  # M1/output/metrics.csv, all runs
    "bar_completeness": 0.9989752179428737,
    "ohlc_validity_rate": 0.9997001394749072,
    "reconciliation_rate": 0.6717754593297017,
    "reconciliation_rate_as_delivered": 0.6389068414735481,
    "rejected_rate": 0.008353259630393985,
    "late_rate": 0.0049992276772186,
}


@needs("postgres", "psycopg")
class TestAggregates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = warehouse.engine()
        warehouse.create_schema(cls.engine)
        with cls.engine.connect() as connection:
            daily = connection.exec_driver_sql("SELECT count(*) FROM dw.fact_bar_daily").scalar()
        if daily != 10_926:
            cls.engine.dispose()
            raise unittest.SkipTest("run the pipeline first: python -m marketsim_m2.pipeline loads the facts these use")
        aggregates.build(cls.engine)

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def sql(self, query: str) -> pd.DataFrame:
        return aggregates.read(self.engine, query)

    def test_rows(self):
        counts = {table: rows for table, (rows, _) in load.checksums(self.engine, aggregates.AGGREGATES).items()}
        # data_quality_metrics: 6 metrics M1 has (25 rows with RUN-TEST twice) + 2 for the missing days (8 rows)
        self.assertEqual(counts, {"symbol_daily_stats": 10_926, "run_daily_market": 369, "data_quality_metrics": 34})

    def test_rebuilding_twice_changes_nothing(self):
        before = load.checksums(self.engine, aggregates.AGGREGATES)
        aggregates.build(self.engine)
        self.assertEqual(load.checksums(self.engine, aggregates.AGGREGATES), before)

    def test_metrics_equal_m1_exactly(self):
        comparison = aggregates.compare_with_m1(self.engine)
        self.assertEqual(len(comparison), 26)
        self.assertTrue(comparison["equal"].all(), comparison[~comparison["equal"]].to_string())
        everything = comparison[comparison["run_id"] == "ALL"].set_index("metric")["value"].to_dict()
        self.assertEqual(everything, M1_VALUES)

    def test_the_warehouse_agrees_with_itself(self):
        self.assertEqual(aggregates.checks(self.engine), {"days": 10_926, "vendor_disagreements": 0, "missing_in_ours": 0,
                                                          "unexpected_days": 0, "first_returns_not_empty": 0})
        units = self.sql("SELECT DISTINCT security_id, volume_unit FROM dw.vendor_comparison WHERE volume_unit <> 1")
        self.assertEqual(units.to_dict("records"), [{"security_id": "SEC006", "volume_unit": 100.0}])  # FENM

    def test_expected_bars_per_day_equal_m1(self):
        ours = self.sql("""
            SELECT e.run_id, e.security_id, e.trading_date, coalesce(a.bars, 0) AS numerator, e.expected_bars AS denominator
            FROM dw.expected_bars e
            LEFT JOIN (SELECT run_id, security_id, trading_date, count(*) AS bars FROM dw.fact_bar_1m
                       WHERE source_file = 'bars_1m.parquet' GROUP BY 1, 2, 3) a USING (run_id, security_id, trading_date)""")
        m1 = pd.read_csv(aggregates.M1_METRICS, parse_dates=["trading_date"])
        m1 = m1[m1["scope"] == "run, symbol, day"][["run_id", "security_id", "trading_date", "numerator", "denominator"]]
        key = ["run_id", "security_id", "trading_date"]
        ours["trading_date"] = pd.to_datetime(ours["trading_date"])
        both = m1.merge(ours, on=key, how="outer", suffixes=("_m1", ""), indicator=True)
        self.assertEqual(len(both), 10_926)
        self.assertTrue((both["_merge"] == "both").all())
        self.assertTrue((both["numerator"] == both["numerator_m1"]).all())
        self.assertTrue((both["denominator"] == both["denominator_m1"]).all())

    def test_returns_recomputed_in_pandas(self):
        key = ["run_id", "security_id", "trading_date"]
        daily = self.sql("SELECT * FROM dw.fact_bar_daily").sort_values(key, ignore_index=True)
        stats = self.sql("SELECT * FROM dw.symbol_daily_stats").sort_values(key, ignore_index=True)
        previous = daily.groupby(["run_id", "security_id"])["adj_close"].shift()
        expected = {
            "log_return": np.log(daily["adj_close"] / previous),
            "overnight_return": np.log(daily["open"] * daily["adj_factor"] / previous),
            "intraday_return": np.log(daily["close"] / daily["open"]),
            "parkinson_term": np.log(daily["high"] / daily["low"]) ** 2,
        }
        for column, values in expected.items():
            with self.subTest(column=column):
                np.testing.assert_allclose(stats[column], values, rtol=1e-12, atol=0, equal_nan=True)
        self.assertEqual(int(stats["log_return"].isna().sum()), 3 * 31)  # each security's first day, in each run

    def test_the_split_is_not_a_drop(self):
        """JORV's split halves its raw price; the adjusted return on that day is an ordinary day's."""
        split = self.sql("""
            SELECT b.run_id, b.trading_date, b.close / lag(b.close) OVER w AS raw_ratio, s.log_return
            FROM dw.fact_bar_daily b JOIN dw.symbol_daily_stats s USING (run_id, security_id, trading_date)
            JOIN (SELECT security_id, event_date FROM dw.fact_event WHERE type = 'split') e USING (security_id)
            WINDOW w AS (PARTITION BY b.run_id, b.security_id ORDER BY b.trading_date)""")
        split = split.merge(self.sql("SELECT event_date FROM dw.fact_event WHERE type = 'split'"),
                            left_on="trading_date", right_on="event_date")
        self.assertEqual(len(split), 3)  # one split day, in each run
        self.assertTrue((split["raw_ratio"] < 0.6).all(), split)  # the raw close halves
        self.assertTrue((split["log_return"].abs() < 0.1).all(), split)

    def test_market_days(self):
        market = self.sql("SELECT * FROM dw.run_daily_market").sort_values(["run_id", "trading_date"], ignore_index=True)
        stats = self.sql("SELECT run_id, security_id, trading_date, log_return FROM dw.symbol_daily_stats")
        stocks = stats[stats["security_id"] != "INDEX"].groupby(["run_id", "trading_date"])["log_return"]
        independent = pd.DataFrame({"up": stocks.apply(lambda r: int((r > 0).sum())),
                                    "down": stocks.apply(lambda r: int((r < 0).sum())),
                                    "mean": stocks.mean()}).reset_index()
        both = market.merge(independent, on=["run_id", "trading_date"])
        self.assertEqual(len(both), 369)
        self.assertTrue((both["stocks_up"] == both["up"]).all())
        self.assertTrue((both["stocks_down"] == both["down"]).all())
        np.testing.assert_allclose(both["mean_stock_return"], both["mean"], rtol=1e-12, equal_nan=True)
        first = market.groupby("run_id").head(1)
        self.assertTrue(first["index_log_return"].isna().all() and first["mean_stock_return"].isna().all())
        self.assertTrue((first["stocks_up"] + first["stocks_down"] == 0).all())
        self.assertTrue(market["index_intraday_vol"].notna().all())
        # Empty until T17's classifier has run (python -m marketsim_m2.regime); then every day has one label.
        self.assertTrue(market["regime_ours"].isna().all() or market["regime_ours"].notna().all())
        self.assertTrue(set(market["regime_ours"].dropna()) <= {"calm", "normal", "stressed"})

    def test_intraday_volatility_recomputed_in_pandas(self):
        for run, day in [("RUN-2025A", "2025-01-07"), ("RUN-2025C", "2025-04-17")]:  # a bad day; the early close
            with self.subTest(run=run, day=day):
                minutes = self.sql(f"""SELECT minute_of_session, adj_close FROM dw.fact_bar_1m
                                       WHERE security_id = 'INDEX' AND run_id = '{run}' AND trading_date = '{day}'
                                       AND source_file = 'bars_1m.parquet'""").sort_values("minute_of_session")
                adjacent = minutes["minute_of_session"].diff() == 1
                returns = np.log(minutes["adj_close"] / minutes["adj_close"].shift())[adjacent]
                sql = self.sql(f"SELECT index_intraday_vol FROM dw.run_daily_market "
                               f"WHERE run_id = '{run}' AND trading_date = '{day}'").iloc[0, 0]
                self.assertAlmostEqual(sql, float(np.sqrt((returns ** 2).sum())), places=12)

    def test_regime_labels_survive_a_rebuild(self):
        with self.engine.connect() as connection:
            transaction = connection.begin()
            try:
                connection.exec_driver_sql("UPDATE dw.run_daily_market SET regime_ours = 'calm' "
                                           "WHERE run_id = 'RUN-2025A' AND trading_date = '2025-03-03'")
                aggregates.build(connection)
                label = connection.exec_driver_sql("SELECT regime_ours FROM dw.run_daily_market "
                                                   "WHERE run_id = 'RUN-2025A' AND trading_date = '2025-03-03'").scalar()
                self.assertEqual(label, "calm")
            finally:
                transaction.rollback()


if __name__ == "__main__":
    unittest.main()
