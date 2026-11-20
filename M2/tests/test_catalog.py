"""T6: the source-file catalogue. Every file described, hashes checked, idempotent, and pointed back to."""
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from marketsim_m2 import catalog, config, readers

COUNTS = {"symbols.csv": 31, "symbol_history.csv": 3, "exchange_calendar.csv": 129, "sim_runs.json": 4,
          "bars_1m.parquet": 4276175, "vendor_daily.csv": 10831, "events.json": 62, "stream_bars.json": 1814,
          "regime_labels.csv": 369}
SMALL = ["symbols.csv", "symbol_history.csv", "sim_runs.json"]


class TestRealPack(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.table = catalog.build_catalog(require_all=True, now="2026-01-01T00:00:00Z")
        cls.by_file = cls.table.set_index("source_file")

    def test_one_row_per_pack_file_with_the_delivered_hash(self):
        self.assertEqual(list(self.table["source_file"]), list(config.RAW_FILES))
        self.assertTrue(self.table["matches_delivery"].all())
        self.assertEqual(dict(zip(self.table["source_file"], self.table["sha256"])), catalog.delivered_hashes(config.RAW_DIR))

    def test_sizes_and_record_counts(self):
        self.assertEqual(self.by_file["row_count"].to_dict(), COUNTS)
        for name in config.RAW_FILES:
            self.assertEqual(self.by_file.loc[name, "size_bytes"], (config.RAW_DIR / name).stat().st_size)
        self.assertEqual(set(self.table["format"]), {"csv", "json", "parquet"})

    def test_per_type_metadata_comes_from_headers_and_footers(self):
        bars = json.loads(self.by_file.loc["bars_1m.parquet", "details"])
        from marketsim.cleaning import EXPECTED_BAR_SCHEMA
        self.assertEqual(bars["columns"], EXPECTED_BAR_SCHEMA)
        self.assertEqual(json.loads(self.by_file.loc["vendor_daily.csv", "details"])["columns"],
                         ["run_id", "date", "ticker", "open", "high", "low", "close", "volume"])
        self.assertEqual(json.loads(self.by_file.loc["stream_bars.json", "details"])["element_types"],
                         {"object": 1801, "string": 13})
        self.assertEqual(json.loads(self.by_file.loc["events.json", "details"])["records_in"], "events")

    def test_a_rerun_changes_nothing(self):
        again = catalog.build_catalog(previous=self.table, now="2099-12-31T00:00:00Z")
        pd.testing.assert_frame_equal(again, self.table)


class FolderTest(unittest.TestCase):
    def setUp(self):
        self._folder = tempfile.TemporaryDirectory()
        self.folder = Path(self._folder.name)
        for name in SMALL:
            shutil.copyfile(config.RAW_DIR / name, self.folder / name)

    def tearDown(self):
        self._folder.cleanup()


class TestChanges(FolderTest):
    def test_same_bytes_give_the_same_hash_whatever_the_name(self):
        shutil.copyfile(self.folder / "symbols.csv", self.folder / "renamed.csv")
        self.assertEqual(catalog.sha256(self.folder / "renamed.csv"), catalog.sha256(self.folder / "symbols.csv"))

    def test_a_changed_file_gets_a_new_hash_and_ingestion_time_and_the_others_keep_theirs(self):
        first = catalog.build_catalog(self.folder, names=SMALL, now="2026-01-01T00:00:00Z")
        text = (self.folder / "symbols.csv").read_text(encoding="utf-8")
        (self.folder / "symbols.csv").write_text(text.replace("Technology", "Technologies", 1), encoding="utf-8")
        second = catalog.build_catalog(self.folder, previous=first, names=SMALL, now="2026-02-01T00:00:00Z")
        times = dict(zip(second["source_file"], second["ingested_at_utc"]))
        self.assertEqual(times, {"symbols.csv": "2026-02-01T00:00:00Z", "symbol_history.csv": "2026-01-01T00:00:00Z",
                                 "sim_runs.json": "2026-01-01T00:00:00Z"})
        self.assertNotEqual(first.loc[0, "sha256"], second.loc[0, "sha256"])

    def test_a_file_that_differs_from_the_delivery_halts(self):
        shutil.copyfile(config.RAW_DIR / "SHA256SUMS", self.folder / "SHA256SUMS")
        (self.folder / "symbol_history.csv").write_bytes((self.folder / "symbol_history.csv").read_bytes() + b"\n")
        with self.assertRaisesRegex(catalog.CatalogHalt, "differ from SHA256SUMS: symbol_history.csv"):
            catalog.build_catalog(self.folder, names=SMALL)

    def test_a_missing_file_halts_when_every_file_is_required(self):
        with self.assertRaisesRegex(catalog.CatalogHalt, "missing.*bars_1m.parquet"):
            catalog.build_catalog(self.folder, require_all=True)


class TestPointingBack(FolderTest):
    def test_every_row_must_point_at_a_catalogued_file(self):
        table = catalog.build_catalog(self.folder, names=SMALL)
        rows = pd.DataFrame({"source_file": ["symbols.csv", "symbols.csv", "sim_runs.json"]})
        counts = catalog.check_points_back(table, {"t": rows})
        self.assertEqual(counts["rows"].tolist(), [1, 2])
        with self.assertRaisesRegex(catalog.CatalogHalt, "t: nowhere.csv"):
            catalog.check_points_back(table, {"t": pd.DataFrame({"source_file": ["nowhere.csv"]})})

    def test_the_door_and_the_catalogue_must_count_the_same_records(self):
        table = catalog.build_catalog(self.folder, names=SMALL)
        empty = readers._quarantine_frame([])
        catalog.check_counts(table, [readers.DoorResult("symbols.csv", readers.HALT, 31, empty, 0.0)])
        with self.assertRaisesRegex(catalog.CatalogHalt, "symbols.csv: door 30, catalogue 31"):
            catalog.check_counts(table, [readers.DoorResult("symbols.csv", readers.HALT, 30, empty, 0.0)])


if __name__ == "__main__":
    unittest.main()
