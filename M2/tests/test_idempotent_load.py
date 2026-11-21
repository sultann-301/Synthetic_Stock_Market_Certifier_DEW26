"""T9: the run-twice test. Loading the warehouse twice gives exactly the same database.

The facts come from the curated tables the pipeline saved for the real pack (M2/data/curated/pack and
M2/data/flattened/pack), so run the pipeline once first; without them, or without PostgreSQL, these
tests are skipped. The dimensions are rebuilt from the raw files, as in test_dimensions.

Loading the real warehouse is its intended state, so those loads are committed. Every deliberately
wrong load is either refused by PostgreSQL and undone, or runs in a transaction the test rolls back.
The real loads take about a minute each, so this is the suite's slow file (about 3 minutes).
"""
import functools
import unittest

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config, warehouse
from marketsim_m2.warehouse import WarehouseHalt, load

try:  # run by `unittest discover -s tests`
    from test_dimensions import frames_from_raw
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_idempotent_load`
    from tests.test_dimensions import frames_from_raw
    from tests.test_services import needs

EXPECTED_ROWS = {"fact_bar_1m": 4_240_455, "fact_bar_daily": 10_926, "fact_vendor_daily": 10_831,
                 "fact_event": 59, "fact_rejected_record": 35_723}
SAVED = config.DATA_DIR / "curated" / "pack" / "canonical_bars.parquet"
NO_SAVED_TABLES = "run the pipeline first: python -m marketsim_m2.pipeline saves the curated tables these tests load"


@functools.lru_cache(maxsize=1)
def saved():
    """(curated, fact frames), read once for the whole file."""
    curated, flattened = load.saved_tables()
    return curated, load.fact_frames(curated, flattened)


@unittest.skipUnless(SAVED.exists(), NO_SAVED_TABLES)
class TestFactRows(unittest.TestCase):
    """The rows of each fact, before any database."""

    @classmethod
    def setUpClass(cls):
        cls.curated, cls.facts = saved()

    def test_counts(self):
        self.assertEqual({table: len(frame) for table, frame in self.facts.items()}, EXPECTED_ROWS)

    def test_the_three_rejected_events_are_left_out(self):
        events = self.facts["fact_event"]
        self.assertFalse({"EV0016", "EV0021", "EV0055"} & set(events["event_id"]))  # CELK, DOVV, YARL
        self.assertTrue(events["security_id"].notna().all())

    def test_each_daily_bar_carries_the_vendor_verdict(self):
        daily = self.facts["fact_bar_daily"]
        self.assertEqual(daily["vendor_status"].value_counts().to_dict(),
                         {"matched": 7_276, "mismatched": 3_555, "missing_at_vendor": 95})
        self.assertEqual(len(self.facts["fact_vendor_daily"]), len(daily) - 95)  # the vendor lacks 95 days
        mismatched = daily["vendor_status"] == "mismatched"
        self.assertTrue((daily.loc[mismatched, "vendor_mismatched_fields"] != "").all())
        self.assertTrue((daily.loc[~mismatched, "vendor_mismatched_fields"] == "").all())

    def test_every_row_names_its_batch_source(self):
        for table in ("fact_bar_1m", "fact_vendor_daily", "fact_event", "fact_rejected_record"):
            frame = self.facts[table]
            with self.subTest(table=table):
                self.assertTrue(frame["source_file"].isin(load.BATCH_FILES).all())
                self.assertTrue(frame["source_row"].notna().all())
                self.assertFalse(frame.duplicated(["source_file", "source_row"]).any())
        self.assertNotIn(load.STREAM_FILE, load.BATCH_FILES)


@needs("postgres", "psycopg")
@unittest.skipUnless(SAVED.exists(), NO_SAVED_TABLES)
class TestRunTwice(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.curated, cls.facts = saved()
        cls.dimensions = frames_from_raw()
        cls.engine = warehouse.engine()
        warehouse.create_schema(cls.engine)
        load.load_dimensions(cls.engine, cls.dimensions)
        load.load_facts(cls.engine, cls.facts)  # the first load

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def test_loading_twice_changes_nothing(self):
        """The brief's test: load again, and every table's row count and checksum stay the same."""
        before = load.snapshot(self.engine)
        dimensions = load.load_dimensions(self.engine, self.dimensions)
        facts = load.load_facts(self.engine, self.facts).set_index("table")
        after = load.snapshot(self.engine)
        self.assertEqual(after, before)  # all 16 tables: (rows, checksum)
        self.assertEqual({table: after[table][0] for table in EXPECTED_ROWS}, EXPECTED_ROWS)
        self.assertEqual(int(dimensions["inserted"].sum() + dimensions["updated"].sum()), 0)
        self.assertEqual(facts["replaced"].to_dict(), EXPECTED_ROWS)  # every fact row was really rewritten
        self.assertEqual(facts["inserted"].to_dict(), EXPECTED_ROWS)

    def test_every_link_holds_and_every_row_names_its_source(self):
        with self.engine.connect() as connection:
            for table in EXPECTED_ROWS:
                links, broken = load.broken_links(connection, table)
                with self.subTest(table=table):
                    self.assertGreater(links, 0)
                    self.assertEqual(broken, 0)
                    self.assertIn(load.rows_without_source(connection, table), (0, None))  # None: daily is derived

    def test_a_failed_load_changes_nothing(self):
        """A bad row anywhere undoes the whole load, even after every old bar was already removed."""
        bars = self.facts["fact_bar_1m"].head(1_000).copy()
        broken_link = bars.copy()
        broken_link.loc[broken_link.index[-1], "security_id"] = "SEC999"
        repeated_key = pd.concat([bars, bars.tail(1)])
        before = load.snapshot(self.engine)
        for name, rows, message in [("a link to no security", broken_link, "SEC999"),
                                    ("a repeated bar_id", repeated_key, "duplicate|duplicated")]:
            with self.subTest(name):
                with self.assertRaisesRegex(WarehouseHalt, message):
                    load.load_facts(self.engine, dict(self.facts, fact_bar_1m=rows))
                self.assertEqual(load.snapshot(self.engine), before)

    def test_the_batch_replaces_only_its_own_slice(self):
        """A stream row (T13) survives a batch load; a batch row no longer in the source leaves."""
        template = self.facts["fact_bar_1m"].iloc[[0]].reset_index(drop=True)
        stream_bar = template.assign(
            bar_id=pd.array(["RUN-2025A|INDEX|2025-07-01T13:30:00Z"], dtype="string"),
            source_file=pd.array([load.STREAM_FILE], dtype="string"), source_row=0,
            bar_start_local=pd.Timestamp("2025-07-01 09:30", tz="America/New_York"),
            bar_start_utc=pd.Timestamp("2025-07-01 13:30", tz="UTC"),
            trading_date=pd.Timestamp("2025-07-01"), minute_of_session=0,
            received_at_utc=pd.Timestamp("2025-07-01 13:31:02", tz="UTC").as_unit("ms"))
        stream_reject = self.facts["fact_rejected_record"].iloc[[0]].reset_index(drop=True).assign(
            source_file=pd.array([load.STREAM_FILE], dtype="string"), source_row=7)
        fewer_bars = self.facts["fact_bar_1m"].head(1_000)
        with self.engine.connect() as connection:
            transaction = connection.begin()
            try:
                load.copy_frame(connection, "fact_bar_1m", stream_bar)
                load.copy_frame(connection, "fact_rejected_record", stream_reject)
                report = load.load_facts(connection, dict(self.facts, fact_bar_1m=fewer_bars)).set_index("table")
                self.assertEqual(report.loc["fact_bar_1m", "kept_outside_slice"], 1)
                self.assertEqual(report.loc["fact_rejected_record", "kept_outside_slice"], 1)
                count = connection.exec_driver_sql("SELECT count(*) FROM dw.fact_bar_1m").scalar()
                self.assertEqual(count, 1_000 + 1)  # the source's 1,000 bars and the stream's one
                kept = connection.execute(sa.text("SELECT source_file, source_row FROM dw.fact_bar_1m "
                                                  "WHERE bar_id = :bar"), {"bar": stream_bar["bar_id"][0]}).one()
                self.assertEqual(tuple(kept), (load.STREAM_FILE, 0))
            finally:
                transaction.rollback()
        with self.engine.connect() as connection:
            self.assertEqual(connection.exec_driver_sql("SELECT count(*) FROM dw.fact_bar_1m").scalar(),
                             EXPECTED_ROWS["fact_bar_1m"])  # rolled back: the real warehouse again


if __name__ == "__main__":
    unittest.main()
