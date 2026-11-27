"""T16: Spark reads the lake and the warehouse; where activity concentrates; the response to it.

Run in the workbench: docker compose exec workbench python -m unittest tests.test_spark_skew
The Spark tests need the stack (Spark and PostgreSQL) and the pipeline's output (the lake and the loaded
warehouse); each is skipped, with the reason, until both are there. About a minute.
"""
import unittest

from marketsim_m2 import storage
from marketsim_m2.spark import session, skew

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_spark_skew`
    from tests.test_services import needs

NO_LAKE = "run the pipeline first: its parquet stage writes the lake Spark reads"
REASONS = {"DUPLICATE_BAR", "UNKNOWN_SYMBOL", "UNKNOWN_RUN", "MALFORMED_TIMESTAMP", "OUTSIDE_SESSION",
           "INVALID_OHLC", "INVALID_NUMERIC_RANGE", "MISSING_REQUIRED_FIELD", "LATE_BEYOND_WATERMARK",
           "UNPARSEABLE_RECORD", "SCHEMA_VIOLATION"}


class TestMetricsAsTheRestApiWritesThem(unittest.TestCase):
    """The parser for Spark's REST metrics, without Spark."""

    def test_plain_count_size_and_per_task_value(self):
        self.assertEqual(skew._metric_total("4,240,455"), 4_240_455)
        self.assertEqual(skew._metric_total("827.0 B"), 827)
        per_task = "total (min, med, max (stageId: taskId))\n22.5 MiB (654.1 KiB, 3.3 MiB, 3.9 MiB (stage 146.0: task 274))"
        self.assertAlmostEqual(skew._metric_total(per_task), 22.5 * 2**20)
        self.assertEqual(skew._per_task(per_task), "654.1 KiB / 3.3 MiB / 3.9 MiB")
        self.assertEqual(skew._per_task("827.0 B"), "")


class SparkCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session.get_spark()
        cls.bars = session.read_bars(cls.spark)
        cls.dims = session.read_dimensions(cls.spark)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), NO_LAKE)
class TestSparkReadsTheData(SparkCase):
    def test_every_bar_and_every_dimension(self):
        self.assertEqual(self.bars.count(), session.BAR_ROWS)
        counts = {name: frame.count() for name, frame in self.dims.items()}
        self.assertEqual(counts, {"dim_run": 3, "dim_symbol": 31, "symbol_history": 3, "symbol_version": 34,
                                  "dim_date": 129, "dim_time": 390})

    def test_wall_clock_times_arrive_as_text(self):
        """PostgreSQL's time columns come as '09:30:00', not as a timestamp on 1 January 1970 (M2-T16-2)."""
        first = self.dims["dim_time"].where("minute_of_session = 0").first()
        self.assertEqual(first["clock_time_local"], "09:30:00")
        self.assertEqual(dict(self.dims["dim_date"].dtypes)["session_open_local"], "string")

    def test_rejects_arrive_with_one_closed_reason(self):
        rejects = session.read_rejects(self.spark)
        reasons = {row["reject_reason"] for row in rejects.select("reject_reason").distinct().collect()}
        self.assertTrue(reasons <= REASONS, reasons - REASONS)
        self.assertEqual(rejects.where(f"source_file = '{skew.BATCH_FILE}'").count(), 35_720)


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), NO_LAKE)
class TestWhereActivityConcentrates(SparkCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.table = skew.concentration(cls.bars, cls.dims, session.read_rejects(cls.spark))

    def scope(self, name):
        return self.table[self.table["scope"] == name]

    def test_every_scope_adds_up_to_every_bar(self):
        for name, keys in (("run", 3), ("security", 31), ("run and security", 93)):
            with self.subTest(scope=name):
                part = self.scope(name)
                self.assertEqual(len(part), keys)
                self.assertEqual(part["rows"].sum(), session.BAR_ROWS)
                self.assertAlmostEqual(part["volume_share"].sum(), 1.0)

    def test_rows_are_even_across_runs_and_rejects_are_not(self):
        runs = self.scope("run").set_index("run_id")
        for share in runs["row_share"]:
            self.assertAlmostEqual(share, 1 / 3, delta=0.001)
        rates = runs["reject_rate"]
        self.assertAlmostEqual(rates["RUN-2025A"], 0.0125, delta=0.0005)  # the roadmap's 1.25 %
        self.assertAlmostEqual(rates["RUN-2025C"], 0.0043, delta=0.0005)  # and 0.43 %
        self.assertGreater(rates["RUN-2025A"], rates["RUN-2025B"])
        self.assertGreater(rates["RUN-2025B"], rates["RUN-2025C"])

    def test_volume_concentrates_where_rows_do_not(self):
        securities = self.scope("security").set_index("ticker")
        self.assertGreater(securities.loc["INDEX", "volume_share"], 0.5)  # it sums its constituents
        self.assertLess(securities.loc["INDEX", "row_share"], 0.04)       # but has one bar a minute, like any stock
        companies = securities[~securities["is_index"].astype(bool)]
        self.assertEqual(companies["volume_share"].idxmax(), "DALN")
        self.assertAlmostEqual(companies.loc["DALN", "volume_share"], 0.094, delta=0.001)
        self.assertLess(companies["row_share"].max(), 0.034)  # no company holds more than its 1/31 of the rows


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), NO_LAKE)
class TestPartitionsAndTheResponse(SparkCase):
    def test_every_layout_holds_every_bar(self):
        table = skew.partitions(self.spark, self.bars)
        for layout, rows in table.groupby("layout")["rows"].sum().items():
            with self.subTest(layout=layout):
                self.assertEqual(rows, session.BAR_ROWS)
        by_run = skew.imbalance(table).set_index("layout").loc["hashed on run_id"]
        self.assertEqual((by_run["partitions"], by_run["empty"]), (4, 1))  # three runs, four partitions

    def test_the_broadcast_keeps_the_bars_where_they_are(self):
        measured, plans = skew.response(self.spark, self.bars, self.dims, repeats=1)
        measured = measured.set_index("variant")
        self.assertEqual(measured["result_rows"].nunique(), 1)  # the same answer every way
        default = measured.loc["Spark's default"]
        ours = measured.loc["explicit broadcast (our response)"]
        self.assertGreaterEqual(default["rows_shuffled"], session.BAR_ROWS)  # every bar moved, then broadcast
        self.assertEqual(ours["join_run"], "BroadcastHashJoin")
        # Only the partial daily sums move: one per group in each reading task, so the count depends on how many
        # tasks the machine's cores give (5,593 on one laptop, 10,392 on another), but is always a tiny share of
        # the 4.2 million bars the default shuffles.
        self.assertLess(ours["rows_shuffled"], default["rows_shuffled"] / 100)
        self.assertEqual(measured.loc["adaptive execution off", "join_run"], "SortMergeJoin")
        self.assertIn("Initial Plan", plans)
        self.assertEqual(self.spark.conf.get("spark.sql.adaptive.enabled"), "true")  # settings put back


if __name__ == "__main__":
    unittest.main()
