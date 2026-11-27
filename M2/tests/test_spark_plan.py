"""T20: S3's physical plan with and without the broadcast response (docs/report.md#spark-analyses-and-plan).

The live tests plan S3 both ways with explain() (nothing runs, a few seconds) and check what the response changes
in the plan; the others check the saved evidence (python -m marketsim_m2.spark.plan). Skipped, with the reason,
until Spark, the lake and the warehouse are there.
"""
import unittest

import pandas as pd

from marketsim_m2 import storage
from marketsim_m2.spark import analyses_sql, plan

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_spark_plan`
    from tests.test_services import needs


class TestTheHints(unittest.TestCase):
    def test_before_has_no_hint_and_after_keeps_them(self):
        self.assertIn("/*+ BROADCAST(v), BROADCAST(g) */", analyses_sql.PAIRS)
        self.assertNotIn("/*+", plan.HINT.sub("", analyses_sql.PAIRS))


@unittest.skipUnless(plan.MEASURED_CSV.exists(), "run python -m marketsim_m2.spark.plan first")
class TestTheEvidence(unittest.TestCase):
    def test_files_hold_both_plans(self):
        for name, path in plan.FILES.items():
            with self.subTest(variant=name):
                text = path.read_text(encoding="utf-8")
                self.assertIn('explain(mode="formatted")', text)
                self.assertIn("== Final Plan ==", text)  # what adaptive execution really ran
                self.assertIn("Scan parquet", text)

    def test_what_the_response_changed(self):
        effect = pd.read_csv(plan.MEASURED_CSV).set_index("variant")
        before, after = effect.loc["before"], effect.loc["after"]
        self.assertEqual((before["planned_sort_merge_joins"], after["planned_sort_merge_joins"]), (14, 2))
        self.assertEqual((before["planned_broadcast_hash_joins"], after["planned_broadcast_hash_joins"]), (0, 12))
        self.assertEqual((before["planned_exchanges"], after["planned_exchanges"]), (31, 15))
        self.assertEqual(before["rows_shuffled"] - after["rows_shuffled"], 30 + 34 + 369 + 34 + 369)  # the dimensions


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
class TestThePlans(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from marketsim_m2.spark import analyses_df, session

        cls.spark = session.get_spark()
        data = analyses_df.inputs(cls.spark)
        cls.plans = {name: plan.formatted(plan.s3(cls.spark, data, response))
                     for name, response in (("before", False), ("after", True))}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_the_response_turns_dimension_joins_into_broadcasts(self):
        before, after = (plan.operators(self.plans[n]) for n in ("before", "after"))
        self.assertEqual(before["SortMergeJoin"], 14)
        self.assertEqual(before["BroadcastHashJoin"], 0)
        self.assertEqual(after["BroadcastHashJoin"], 12)   # dim_symbol, symbol_version, regimes; 2 sides x 2 branches
        self.assertEqual(after["SortMergeJoin"], 2)        # the self-join of the returns, one per branch
        self.assertEqual(after["BroadcastExchange"], 12)
        self.assertLess(after["Exchange"], before["Exchange"])
        self.assertLess(after["Sort"], before["Sort"])

    def test_both_read_the_same_data_the_same_way(self):
        for name, text in self.plans.items():
            with self.subTest(variant=name):
                self.assertEqual(text.count("Scan parquet"), 4 * 2)  # tree and details: 2 branches x 2 sides
                self.assertIn("ReadSchema: struct<security_id:string,trading_date:date,minute_of_session:bigint,close:double,adj_factor:double>", text)
                self.assertIn('WHERE ("is_index" IS NOT NULL) AND (NOT ("is_index" = true))', text)  # pushed to PostgreSQL

    def test_the_self_join_is_on_run_and_day(self):
        self.assertIn("Join condition: (security_id", self.plans["after"])
        self.assertIn("hashpartitioning(run_id", self.plans["after"])


if __name__ == "__main__":
    unittest.main()
