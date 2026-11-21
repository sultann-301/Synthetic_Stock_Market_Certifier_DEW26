"""T11: the bars as partitioned Parquet (and CSV), written and read with DuckDB.

Most tests write every layout of a small sample (two securities, January to March, all three runs) into
a temporary folder, so they are quick and leave nothing behind. The last two check the pipeline's own copy
for Spark (data/lake/canonical_bars), from DuckDB and from Spark itself; they are skipped until the pipeline
has written it (and the second while Spark is not running).
"""
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from marketsim_m2 import config, storage

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_storage`
    from tests.test_services import needs

NO_CURATED = "run the pipeline first: it saves the curated bars these tests read"


@unittest.skipUnless(storage.CURATED_BARS.exists(), NO_CURATED)
class TestLayouts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        cls.root = Path(cls.folder.name)
        cls.sample = cls.root / "sample.parquet"
        cls.con = storage.connect()
        cls.con.execute(f"COPY (SELECT * FROM read_parquet('{storage.CURATED_BARS.as_posix()}') "
                        f"WHERE security_id IN ('INDEX', 'SEC004') AND trading_date < '2025-04-01') "
                        f"TO '{cls.sample.as_posix()}' (FORMAT parquet)")
        cls.expected = storage.fingerprint(cls.con, f"({storage.lake_select(cls.sample)})")
        for item in storage.LAYOUTS:
            storage.write(item, cls.root, cls.sample, cls.con)

    @classmethod
    def tearDownClass(cls):
        cls.con.close()
        cls.folder.cleanup()

    def test_every_layout_holds_the_same_rows(self):
        self.assertGreater(self.expected[0], 50_000)
        for item in storage.LAYOUTS:
            with self.subTest(layout=item.name):
                self.assertEqual(storage.fingerprint(self.con, storage.scan(item, self.root)), self.expected)

    def test_folders_are_named_after_their_key(self):
        item = storage.layout("parquet_by_run_month")
        folders = {path.parent.relative_to(self.root / item.name).as_posix()
                   for path in storage.files(item, self.root)}
        self.assertEqual(folders, {f"run_id={run}/trading_month=2025-0{month}"
                                   for run in ("RUN-2025A", "RUN-2025B", "RUN-2025C") for month in (1, 2, 3)})
        inside = pq.read_schema(storage.files(item, self.root)[0]).names
        self.assertNotIn("run_id", inside)  # the key lives in the folder name, not in the file
        back = self.con.execute(f"SELECT DISTINCT run_id, trading_month, strftime(trading_date, '%Y-%m') "
                                f"FROM {storage.scan(item, self.root)}").fetchall()
        self.assertTrue(all(month == from_date for _, month, from_date in back))
        self.assertEqual(len(back), 9)

    def test_one_run_reads_only_its_folders(self):
        expected = {"parquet_one_file_zstd": 1, "parquet_by_run": 1, "parquet_by_run_month": 3}
        for name, read in expected.items():
            item = storage.layout(name)
            with self.subTest(layout=name):
                text = storage.plan(self.con, storage.query_sql("q1_one_run", item, self.root))
                self.assertEqual(storage.files_read(text), read)

    def test_every_layout_gives_the_same_answers(self):
        for query in storage.QUERIES:
            answers = [self.con.execute(storage.query_sql(query, item, self.root)).fetchall()
                       for item in storage.LAYOUTS]
            with self.subTest(query=query):
                self.assertTrue(answers[0])
                self.assertTrue(all(answer == answers[0] for answer in answers))

    def test_the_csv_keeps_an_empty_text_apart_from_a_missing_one(self):
        csv = storage.scan(storage.layout("csv"), self.root)
        empty, missing = self.con.execute(f"SELECT count(*) FILTER (WHERE quality_flags = ''), "
                                          f"count(*) FILTER (WHERE quality_flags IS NULL) FROM {csv}").fetchone()
        self.assertGreater(empty, 0)
        self.assertEqual(missing, 0)

    def test_types_spark_can_read(self):
        """Microsecond timestamps (Spark cannot read nanoseconds); a local wall clock; dates as dates."""
        schema = pq.read_schema(storage.target(storage.layout("parquet_one_file_zstd"), self.root))
        self.assertEqual(schema.field("bar_start_local").type, pa.timestamp("us"))
        self.assertEqual(schema.field("bar_start_utc").type, pa.timestamp("us", tz="UTC"))
        self.assertEqual(schema.field("received_at_utc").type, pa.timestamp("us", tz="UTC"))
        self.assertEqual(schema.field("trading_date").type, pa.date32())
        first = self.con.execute(f"SELECT bar_start_local, bar_start_utc FROM "
                                 f"{storage.scan(storage.layout('parquet_by_run'), self.root)} "
                                 f"ORDER BY bar_start_utc LIMIT 1").fetchone()
        self.assertEqual(first[0].strftime("%H:%M"), "09:30")  # New York wall clock
        self.assertEqual(first[1].strftime("%H:%M"), "14:30")  # the same instant in UTC (winter)

    def test_compression_and_sorting(self):
        sizes = {name: sum(p.stat().st_size for p in storage.files(storage.layout(name), self.root))
                 for name in ("csv", "parquet_one_file_snappy", "parquet_one_file_zstd")}
        self.assertLess(sizes["parquet_one_file_zstd"], sizes["parquet_one_file_snappy"])
        self.assertLess(sizes["parquet_one_file_snappy"], sizes["csv"])

    def test_every_file_is_sorted(self):
        """Inside each file, by security and then time, as stored (pyarrow reads a file in its own order)."""
        for name in ("parquet_by_run", "parquet_by_run_month", "parquet_by_run_day"):
            for path in storage.files(storage.layout(name), self.root):
                rows = pq.read_table(path, columns=["security_id", "bar_start_utc"]).to_pandas()
                key = list(zip(rows["security_id"], rows["bar_start_utc"]))
                with self.subTest(file=path.relative_to(self.root).as_posix()):
                    self.assertEqual(key, sorted(key))
                    self.assertEqual(path.name, "data_0.parquet")  # one file per folder


@unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
class TestLake(unittest.TestCase):
    def test_the_lake_holds_the_curated_bars(self):
        con = storage.connect()
        item = storage.layout(storage.CHOSEN)
        lake = storage.Layout(storage.LAKE_BARS.name, item.format, item.partition_by, item.compression)
        self.assertEqual(len(storage.files(lake, storage.LAKE_BARS.parent)), 3)  # one folder per run
        held = storage.fingerprint(con, storage.scan(lake, storage.LAKE_BARS.parent))
        self.assertEqual(held[0], storage.ROWS)
        self.assertEqual(held, storage.fingerprint(con, f"({storage.lake_select()})"))
        con.close()


@needs("spark connect", "pyspark")
@unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
class TestSparkReadsTheLake(unittest.TestCase):
    def test_spark_reads_the_lake_with_its_key(self):
        """Phase 4 reads this copy: Spark sees every bar, the run from the folder name, and its types."""
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.remote(config.SPARK_REMOTE).getOrCreate()
        bars = spark.read.parquet(f"{config.SPARK_DATA_DIR}/lake/{storage.LAKE_BARS.name}")
        self.assertEqual(bars.count(), storage.ROWS)
        types = dict(bars.dtypes)
        self.assertEqual(types["run_id"], "string")  # from the folder names
        self.assertEqual(types["trading_date"], "date")
        self.assertEqual(types["bar_start_utc"], "timestamp")
        self.assertIn(types["bar_start_local"], ("timestamp_ntz", "timestamp"))
        runs = {row["run_id"]: row["count"] for row in bars.groupBy("run_id").count().collect()}
        self.assertEqual(runs, {"RUN-2025A": 1_413_522, "RUN-2025B": 1_413_467, "RUN-2025C": 1_413_466})


if __name__ == "__main__":
    unittest.main()
