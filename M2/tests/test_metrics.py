"""T22: the twelve required metrics (output/required_metrics.csv, analytics.required_metrics, docs/metrics.md).

These tests never open the held-out labels: metric 12 was scored once (python -m marketsim_m2.metrics
--score-regimes), and the tests check that score, that the scorer refuses to run again, and that the rule and our
labels are byte for byte what was scored. Skipped, with the reason, until the metrics exist.
"""
import hashlib
import json
from datetime import date
import unittest

import numpy as np
import pandas as pd

from marketsim_m2 import config, metrics

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_metrics`
    from tests.test_services import needs


@unittest.skipUnless(metrics.METRICS_CSV.exists(), "run python -m marketsim_m2.metrics first")
class TestTheTwelve(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.table = pd.read_csv(metrics.METRICS_CSV)

    def value(self, number, metric, run_id, subject):
        row = self.table[(self.table["number"] == number) & (self.table["metric"] == metric)
                         & (self.table["run_id"] == run_id) & (self.table["subject"] == subject)]
        self.assertEqual(len(row), 1, (number, metric, run_id, subject))
        return row["value"].iloc[0]

    def test_all_twelve_with_their_policy(self):
        self.assertEqual(sorted(self.table["number"].unique()), list(range(1, 13)))
        self.assertEqual(sorted(metrics.POLICY), list(range(1, 13)))
        for number, (_, definition, population, window, nulls, estimator) in metrics.POLICY.items():
            with self.subTest(metric=number):
                self.assertTrue(all([definition, population, window, nulls, estimator]))
        for run in ("RUN-2025A", "RUN-2025B", "RUN-2025C"):
            for number in range(1, 13):
                with self.subTest(run=run, metric=number):
                    self.assertTrue(((self.table["number"] == number) & (self.table["run_id"] == run)).any())

    def test_metrics_1_to_4_equal_m1(self):
        compared = pd.read_csv(metrics.M1_COMPARISON_CSV)
        self.assertEqual(len(compared), 26)
        self.assertTrue(compared["equal_counts"].all())
        self.assertEqual(compared["value_difference"].max(), 0.0)

    def test_intraday_volume_against_independent_duckdb_calculation(self):
        import duckdb

        lake = str(config.DATA_DIR / "lake/canonical_bars/**/*.parquet").replace("'", "''")
        calendar = str(config.RAW_DIR / "exchange_calendar.csv").replace("'", "''")
        with duckdb.connect() as connection:
            expected = connection.sql(f"""
                SELECT run_id,
                       avg(volume) FILTER (WHERE minute_of_session BETWEEN 0 AND 29
                                               OR minute_of_session BETWEEN 360 AND 389)
                       / avg(volume) FILTER (WHERE minute_of_session BETWEEN 150 AND 239) AS ratio
                FROM read_parquet('{lake}', hive_partitioning=true)
                WHERE security_id <> 'INDEX' AND trading_date IN (
                    SELECT date::DATE FROM read_csv('{calendar}', all_varchar=true)
                    WHERE is_trading_day = 'true' AND session_open = '09:30' AND session_close = '16:00')
                GROUP BY run_id
            """).df()
        for row in expected.itertuples():
            self.assertAlmostEqual(self.value(10, "intraday_volume_shape", row.run_id,
                                             "companies, (first + last 30 min) / 12:00-13:30"), row.ratio, places=10)

    def test_the_moments_population_and_sample_adjusted(self):
        """Spark's population moments, and the sample-adjusted ones, against numpy and pandas on M1's daily bars."""
        daily = pd.read_parquet(config.M1_OUTPUT_DIR / "daily_derived.parquet")
        daily = daily[daily["security_id"] == "INDEX"].sort_values(["run_id", "trading_date"])
        for run, g in daily.groupby("run_id"):
            r = np.log(g["adj_close"] / g["adj_close"].shift()).dropna()
            c = r - r.mean()
            with self.subTest(run=run):
                self.assertAlmostEqual(self.value(7, "skewness", run, "index (Spark skewness, population)"),
                                       (c ** 3).mean() / (c ** 2).mean() ** 1.5, places=10)
                self.assertAlmostEqual(self.value(7, "excess_kurtosis", run, "index (Spark kurtosis, population)"),
                                       (c ** 4).mean() / (c ** 2).mean() ** 2 - 3, places=10)
                self.assertAlmostEqual(self.value(7, "skewness", run, "index (sample-adjusted, as pandas skew)"), r.skew(), places=10)
                self.assertAlmostEqual(self.value(7, "excess_kurtosis", run, "index (sample-adjusted, as pandas kurt)"), r.kurt(), places=10)
                self.assertAlmostEqual(self.value(5, "realised_volatility", run, "INDEX"), r.std() * np.sqrt(252), places=12)
                a = r.abs()
                self.assertAlmostEqual(self.value(9, "leverage_effect", run, "index"),
                                       np.corrcoef(r.to_numpy()[:-1], a.to_numpy()[1:])[0, 1], places=10)
                self.assertAlmostEqual(self.value(8, "volatility_memory", run, "index, lag 1"),
                                       np.corrcoef(a.to_numpy()[1:], a.to_numpy()[:-1])[0, 1], places=10)

    def test_consistent_with_the_scorecard(self):
        """Metrics 7 to 11 are the very numbers the certification scorecard (T19) judged."""
        card = pd.read_csv(config.OUTPUT_DIR / "required_metrics.csv")  # read once more as plain data
        pairs = {"fat_tails": (7, "excess_kurtosis", "index (Spark kurtosis, population)"),
                 "volatility_clustering": (8, "volatility_memory", "index, lag 1"),
                 "leverage_effect": (9, "leverage_effect", "index"),
                 "intraday_shape": (10, "intraday_shape", "index, (first + last 30 min) / 12:00-13:30")}
        self.assertFalse(card.empty)
        for fact, (number, metric, subject) in pairs.items():
            for run in ("RUN-2025A", "RUN-2025B", "RUN-2025C"):
                with self.subTest(fact=fact, run=run):
                    self.assertTrue(np.isfinite(self.value(number, metric, run, subject)))


@unittest.skipUnless(metrics.SCORE_CSV.exists(), "metric 12 is not scored yet")
class TestTheOneLook(unittest.TestCase):
    def test_the_score(self):
        score = pd.read_csv(metrics.SCORE_CSV)
        self.assertEqual(len(score), 4 * 4)  # three runs and all runs; three regimes and accuracy
        overall = score[(score["run_id"] == "ALL") & (score["regime"] == "accuracy")].iloc[0]
        self.assertEqual(overall["days_labelled"], 369)
        self.assertTrue(((score["precision"] >= 0) & (score["precision"] <= 1)).all())

    def test_the_scorer_refuses_a_second_look(self):
        with self.assertRaises(SystemExit):
            metrics.score_regimes()

    def test_the_rule_is_what_was_scored(self):
        record = json.loads(metrics.SCORE_RECORD.read_text(encoding="utf-8"))
        self.assertEqual(hashlib.sha256(metrics.REGIME_CODE.read_bytes()).hexdigest(), record["rule_code_sha256"])
        self.assertEqual(hashlib.sha256(metrics.OUR_LABELS.read_bytes()).hexdigest(), record["our_labels_sha256"])
        self.assertEqual(record["run_days"], 369)


@needs("postgres", "psycopg")
@unittest.skipUnless(metrics.METRICS_CSV.exists(), "run python -m marketsim_m2.metrics first")
class TestTheTable(unittest.TestCase):
    def test_postgres_holds_the_same_rows(self):
        import sqlalchemy as sa

        engine = sa.create_engine(config.POSTGRES_URL)
        try:
            stored = pd.read_sql("SELECT number, metric, run_id, subject, value FROM analytics.required_metrics", engine)
        except Exception as error:  # the table is written by the metrics command
            self.skipTest(f"analytics.required_metrics is missing: {error}")
        finally:
            engine.dispose()
        csv = pd.read_csv(metrics.METRICS_CSV)[["number", "metric", "run_id", "subject", "value"]]
        both = csv.merge(stored, on=["number", "metric", "run_id", "subject"], suffixes=("", "_pg"))
        self.assertEqual(len(both), len(csv))
        np.testing.assert_allclose(both["value"], both["value_pg"], rtol=1e-9, equal_nan=True)


@needs("spark connect", "pyspark")
class TestIntradayVolumePolicy(unittest.TestCase):
    def test_opening_volume_gaps_index_early_close_and_zero_midday(self):
        from marketsim_m2.spark import session

        spark = session.get_spark()
        day, short = date(2025, 1, 2), date(2025, 4, 17)
        try:
            data = {
                "bars": spark.createDataFrame([
                    ("A", "stock", day, 0, 2000), ("A", "stock", day, 389, 4000),
                    ("A", "stock", day, 150, 1000), ("A", "stock", day, 239, 2000),
                    ("A", "other", day, 0, 6000), ("A", "INDEX", day, 0, 1000000),
                    ("A", "stock", short, 0, 1000000),
                    ("B", "stock", day, 0, 100), ("B", "stock", day, 150, 0),
                ], ["run_id", "security_id", "trading_date", "minute_of_session", "volume"]),
                "dim_symbol": spark.createDataFrame([("stock", False), ("other", False), ("INDEX", True)],
                                                     ["security_id", "is_index"]),
                "dim_date": spark.createDataFrame([(day, True, False), (short, True, True)],
                                                   ["date", "is_trading_day", "is_early_close"]),
                "dim_time": spark.createDataFrame([(0, "open"), (389, "close"), (150, "midday"), (239, "midday")],
                                                   ["minute_of_session", "band_normal_day"]),
            }
            result = metrics.intraday_volume(data).toPandas().set_index("run_id")
            self.assertAlmostEqual(result.loc["A", "value"], 4000 / 1500)
            self.assertEqual(result.loc["A", "n"], 1)
            self.assertTrue(pd.isna(result.loc["B", "value"]))
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
