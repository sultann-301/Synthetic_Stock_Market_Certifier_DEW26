"""T23 (bonus): A3's rolling correlation with a Window spec against a version without one.

The live test computes both in Spark (about 25 s) and needs the stack, the lake and the warehouse; the other
checks the saved result (python -m marketsim_m2.spark.window_check). Skipped, with the reason, otherwise.
"""
import unittest

import pandas as pd

from marketsim_m2 import storage
from marketsim_m2.spark import window_check

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_window_check`
    from tests.test_services import needs


def assert_agree(case, result):
    case.assertTrue(result["agree"])
    case.assertEqual((result["rows"], result["rows_window"], result["rows_self_join"]), (144_480, 144_480, 144_480))
    case.assertEqual((result["correlations_window"], result["correlations_self_join"]), (119_742, 119_742))
    case.assertEqual((result["days_differ"], result["empty_differ"], result["outside_tolerance"]), (0, 0, 0))
    case.assertLessEqual(result["largest_difference"], window_check.TOLERANCE)
    case.assertEqual(result["empty_short_frames"], 144_480 - 119_742)  # every empty one has fewer than 20 days
    case.assertEqual(result["pairs"], 3 * 434)


@unittest.skipUnless(window_check.CHECK_CSV.exists(), "run python -m marketsim_m2.spark.window_check first")
class TestTheSavedCheck(unittest.TestCase):
    def test_the_two_versions_agree(self):
        assert_agree(self, pd.read_csv(window_check.CHECK_CSV).iloc[0].to_dict())


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
class TestBothInSpark(unittest.TestCase):
    def test_window_and_self_join_agree_everywhere(self):
        from marketsim_m2.spark import session

        spark = session.get_spark()
        try:
            result = window_check.compare(spark)
        finally:
            spark.stop()
        assert_agree(self, result)
        self.assertEqual(result["persisted_rows"], result["rows_window"])  # the same as analytics.rolling_correlation


if __name__ == "__main__":
    unittest.main()
