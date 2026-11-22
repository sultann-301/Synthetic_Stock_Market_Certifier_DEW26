"""T21: two Spark analyses validated against an independent calculation on a fixed-seed sample.

The checks themselves are tested without a database (the tolerances catch what they should); the validation
runs against PostgreSQL's analytics tables and M1's files, and is skipped, with the reason, until they exist.
"""
import unittest

import pandas as pd

from marketsim_m2 import config, validate

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_validate`
    from tests.test_services import needs


class TestTheTolerances(unittest.TestCase):
    def test_half_a_cent_passes_and_more_fails(self):
        prices = pd.Series([10.0, 20.0, 30.0])
        self.assertTrue(validate._check("A1", "close", "", "price", prices + 0.004, prices)["passed"])
        failed = validate._check("A1", "close", "", "price", prices + [0, 0, 0.006], prices)
        self.assertFalse(failed["passed"])
        self.assertEqual(failed["rows_outside"], 1)

    def test_counts_must_be_exact_and_missing_values_agree(self):
        self.assertFalse(validate._check("S4", "bars", "", "exact", pd.Series([390, 389]), pd.Series([390, 390]))["passed"])
        self.assertTrue(validate._check("S4", "bars", "", "exact", pd.Series([None, 1.0]), pd.Series([None, 1.0]))["passed"])
        self.assertFalse(validate._check("A1", "r", "", "ratio", pd.Series([0.1]), pd.Series([0.1 + 2e-9]))["passed"])


@needs("postgres", "psycopg")
@unittest.skipUnless(validate.M1_DAILY.exists() and validate.M1_REJECTS.exists(), "M1's outputs are missing")
class TestTheValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import sqlalchemy as sa

        engine = sa.create_engine(config.POSTGRES_URL)
        tables = set(pd.read_sql("SELECT table_name FROM information_schema.tables WHERE table_schema = 'analytics'",
                                 engine)["table_name"])
        engine.dispose()
        if not {"daily_ohlcv", "completeness_and_rejects"} <= tables:
            raise unittest.SkipTest("run python -m marketsim_m2.spark.run first")
        cls.checks, cls.sample = validate.run()

    def test_every_check_passes(self):
        failed = self.checks[~self.checks["passed"]]
        self.assertTrue(failed.empty, failed.to_string())
        self.assertEqual(set(self.checks["analysis"]), {"A1", "S4"})

    def test_the_sample_is_fixed_and_the_right_size(self):
        a1 = self.sample[self.sample["analysis"] == "A1"]
        s4 = self.sample[self.sample["analysis"] == "S4"]
        self.assertEqual(len(a1), validate.A1_SAMPLE)
        self.assertFalse(a1.duplicated(["run_id", "security_id", "trading_date"]).any())
        self.assertEqual(len(s4), validate.S4_SAMPLE * 3 + 2)  # every run, plus ZZZT and RUN-TEST
        _, again = validate.run()
        pd.testing.assert_frame_equal(self.sample.reset_index(drop=True), again.reset_index(drop=True))

    def test_the_independent_side_adds_up(self):
        import duckdb

        con = duckdb.connect()
        theirs = validate.independent_s4(con)
        con.close()
        self.assertEqual(theirs["expected_bars"].sum(), 4_244_805)
        self.assertEqual(theirs["accepted_bars"].sum(), 4_240_455)
        self.assertEqual(theirs["rejected_bars"].sum(), 35_720)
        self.assertAlmostEqual(theirs["accepted_bars"].sum() / theirs["expected_bars"].sum(), 0.998975, places=6)


if __name__ == "__main__":
    unittest.main()
