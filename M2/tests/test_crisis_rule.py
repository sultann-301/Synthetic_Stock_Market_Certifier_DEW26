"""Execute S5's SQL on small inputs without requiring a running Spark/Postgres stack."""
import unittest

import duckdb

from marketsim_m2.spark import analyses_sql


class TestCrisisRule(unittest.TestCase):
    def test_positive_zero_negative_and_missing_paired_increases(self):
        with duckdb.connect() as con:
            con.execute("CREATE TABLE daily_ohlcv (run_id VARCHAR, trading_date DATE, log_return DOUBLE, "
                        "abs_log_return DOUBLE, is_index BOOLEAN)")
            con.execute("CREATE TABLE volatility_memory (run_id VARCHAR, autocorrelation DOUBLE, pairs BIGINT, "
                        "is_index BOOLEAN, lag INTEGER)")
            con.execute("CREATE TABLE bars (run_id VARCHAR, security_id VARCHAR, trading_date DATE, "
                        "minute_of_session INTEGER, adj_close DOUBLE)")
            con.execute("CREATE TABLE dim_time (minute_of_session INTEGER, band_normal_day VARCHAR)")
            con.execute("CREATE TABLE dim_date (date DATE, is_early_close BOOLEAN)")
            con.execute("CREATE TABLE dim_run_ids (run_id VARCHAR)")
            con.execute("CREATE TABLE pair_regime_correlation (run_id VARCHAR, security_a VARCHAR, "
                        "security_b VARCHAR, regime VARCHAR, relation VARCHAR, correlation DOUBLE)")
            for run, rises in [("tiny", [0.000001]), ("mixed", [-0.1, 0.100002]),
                               ("zero", [0.0]), ("negative", [-0.01]), ("missing", [])]:
                con.execute("INSERT INTO dim_run_ids VALUES (?)", [run])
                for i, rise in enumerate(rises):
                    for state, value in [("calm", 0.2), ("stressed", 0.2 + rise)]:
                        con.execute("INSERT INTO pair_regime_correlation VALUES (?, 'A', ?, ?, 'all', ?)",
                                    [run, str(i), state, value])
            # A calm-only pair must not enter the paired comparison.
            con.execute("INSERT INTO pair_regime_correlation VALUES ('missing', 'A', 'B', 'calm', 'all', 0.2)")
            card = con.execute(analyses_sql.S5).df()
        crisis = card[card.stylized_fact == "crisis_correlation"].set_index("run_id")
        self.assertEqual(crisis.passed.to_dict(),
                         {"tiny": True, "mixed": True, "zero": False, "negative": False, "missing": False})
        measured = crisis.drop(index="missing")
        self.assertTrue(measured.threshold.eq(0).all())
        self.assertTrue(measured.null_model.str.contains("no statistical confidence claim").all())
        self.assertFalse(measured.note.str.contains("beyond the noise").any())
        self.assertAlmostEqual(crisis.loc["mixed", "value"], 0.000001)
        self.assertEqual(crisis.loc["missing", "note"], "not measurable: no data for this run")


if __name__ == "__main__":
    unittest.main()
