"""T8: the catalogue and the dimensions, built from the raw pack and upserted into the warehouse.

The frames are rebuilt here from the raw files with M1's own functions, so the tests need no earlier
pipeline run. Loading the real dimensions is the warehouse's intended state, so it is committed; every
deliberately wrong load happens in a transaction that is rolled back.
"""
import unittest
from datetime import time

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import catalog, config, flatten
from marketsim_m2.warehouse import load

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_dimensions`
    from tests.test_services import needs


def frames_from_raw() -> dict:
    from marketsim import cleaning as c

    raw = config.RAW_DIR
    symbols = c.clean_symbols(c.read_symbols(raw / "symbols.csv"))
    history = c.clean_symbol_history(c.read_symbol_history(raw / "symbol_history.csv"))
    runs = c.clean_sim_runs(c.read_sim_runs(raw / "sim_runs.json"))
    curated = {"symbols": symbols, "symbol_versions": c.build_symbol_versions(symbols, history, runs),
               "exchange_calendar": c.clean_calendar(c.read_calendar(raw / "exchange_calendar.csv"))}
    return load.dimension_frames(catalog.build_catalog(previous=catalog.read_catalog()), flatten.flatten(), curated)


class TestDimensionRows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.frames = frames_from_raw()

    def test_counts(self):
        self.assertEqual({table: len(frame) for table, frame in self.frames.items()},
                         {"source_file_catalog": 9, "dim_run": 3, "dim_symbol": 31, "symbol_history": 3,
                          "symbol_version": 34, "dim_date": 129, "dim_time": 390})

    def test_symbols_take_their_latest_version(self):
        symbols = self.frames["dim_symbol"].set_index("security_id")
        self.assertEqual(symbols.loc["SEC022", "sector"], "Technology")  # symbols.csv says Energy; the history wins
        self.assertEqual(symbols.loc["SEC017", "ticker"], "ORBX")
        self.assertEqual(symbols.loc["SEC009", "source_row"], 8)  # the copy M1 kept, not its duplicate at row 30
        self.assertEqual(symbols.loc["INDEX", ["source_file", "is_index"]].tolist(), ["sim_runs.json", True])
        self.assertTrue(pd.isna(symbols.loc["INDEX", "source_row"]))
        history = self.frames["symbol_history"].set_index("security_id")
        self.assertEqual(history.loc["SEC022", ["old_value", "new_value"]].tolist(), ["Energy", "Technology"])

    def test_dates(self):
        dates = self.frames["dim_date"].set_index("date")
        self.assertEqual(int(dates["is_trading_day"].sum()), 124)
        self.assertEqual(dates.loc["2025-04-17", ["session_minutes", "is_early_close", "trading_day_number"]].tolist(),
                         [210, True, 74])
        self.assertEqual(dates.loc["2025-07-01", ["in_batch_window", "trading_day_number"]].tolist(), [False, 124])
        self.assertTrue(pd.isna(dates.loc["2025-04-18", "trading_day_number"]))  # Good Friday

    def test_minutes_and_their_bands(self):
        minutes = self.frames["dim_time"].set_index("minute_of_session")
        self.assertEqual((minutes.loc[0, "clock_time_local"], minutes.loc[389, "clock_time_local"]), (time(9, 30), time(15, 59)))
        self.assertEqual(minutes["band_normal_day"].value_counts().to_dict(),
                         {"other": 240, "midday": 90, "open": 30, "close": 30})
        self.assertEqual(load.band_on_a_normal_day(195, time(12, 45), session_minutes=210), "close")  # 17 April
        self.assertEqual(load.band_on_a_normal_day(165, time(12, 15), session_minutes=210), "midday")


@needs("postgres", "psycopg")
class TestLoad(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from marketsim_m2 import warehouse

        cls.frames = frames_from_raw()
        cls.engine = warehouse.engine()
        warehouse.create_schema(cls.engine)
        load.load_dimensions(cls.engine, cls.frames)

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def test_loading_twice_changes_nothing(self):
        before = load.checksums(self.engine, self.frames)
        report = load.load_dimensions(self.engine, self.frames).set_index("table")
        self.assertEqual(int(report["inserted"].sum() + report["updated"].sum()), 0)
        self.assertTrue((report["unchanged"] == report["rows"]).all())
        self.assertEqual(load.checksums(self.engine, self.frames), before)

    def test_every_table_reads_back_identical(self):
        self.assertTrue(load.round_trip(self.engine, self.frames)["identical"].all())

    def in_rolled_back_transaction(self, action):
        with self.engine.connect() as connection:
            transaction = connection.begin()
            try:
                return action(connection)
            finally:
                transaction.rollback()

    def test_a_changed_row_is_updated_in_place(self):
        changed = self.frames["dim_symbol"].copy()
        changed.loc[changed["security_id"] == "SEC001", "company_name"] = "Renamed Systems"
        report = self.in_rolled_back_transaction(lambda c: load.upsert(c, "dim_symbol", changed, ["security_id"]))
        self.assertEqual((report["inserted"], report["updated"], report["unchanged"]), (0, 1, 30))

    def test_a_row_no_longer_in_the_source_is_kept_and_reported(self):
        fewer = self.frames["dim_time"].iloc[:-1]
        report = self.in_rolled_back_transaction(lambda c: load.upsert(c, "dim_time", fewer, ["minute_of_session"]))
        self.assertEqual(report["kept_not_in_source"], 1)

    def test_each_trading_day_has_its_own_bands(self):
        with self.engine.connect() as connection:
            early = dict(connection.execute(sa.text(
                "SELECT band, count(*) FROM dw.trading_minute WHERE trading_date = '2025-04-17' GROUP BY band")).all())
            total = connection.execute(sa.text("SELECT count(*) FROM dw.trading_minute")).scalar()
        self.assertEqual(early, {"open": 30, "other": 120, "midday": 30, "close": 30})
        self.assertEqual(total, 124 * 390 - 180)  # 124 trading days, one of them 180 minutes short: 48,180


if __name__ == "__main__":
    unittest.main()
