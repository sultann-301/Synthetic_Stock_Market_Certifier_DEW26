"""T5: runs, events and the symbol history flattened in DuckDB, equal to M1's pandas tables."""
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from marketsim_m2 import config, flatten, readers
from marketsim_m2.contracts.reasons import RejectReason


class TestRealPack(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tables = flatten.flatten()

    def test_each_table_equals_m1s_pandas_table(self):
        comparison = flatten.compare_with_m1(self.tables)
        self.assertTrue(comparison["equal"].all(), comparison.to_string())
        self.assertEqual(comparison.set_index("table")["rows"].to_dict(),
                         {"sim_runs": 3, "events": 62, "symbol_history": 3})

    def test_runs_keep_m1s_decisions(self):
        runs = self.tables["sim_runs"].set_index("run_id")
        self.assertEqual(runs.loc["RUN-2025B", "source_index"], 3)  # the later of its two exports
        self.assertEqual(runs.loc["RUN-2025B", "created_at_utc"], pd.Timestamp("2025-07-03 09:20", tz="UTC"))
        self.assertEqual(runs.loc["RUN-2025C", ["sigma_annual_raw", "sigma_annual", "quality_flags"]].tolist(),
                         [18.0, 0.18, "SIGMA_PERCENT_UNITS"])
        self.assertEqual(runs.loc["RUN-2025A", ["variance_multiplier_calm", "variance_multiplier_stressed",
                                                "p_calm_to_calm", "p_stressed_to_stressed"]].tolist(), [0.5, 2.8, 0.97, 0.96])

    def test_events_become_one_row_each_with_their_own_details(self):
        events = self.tables["events"]
        self.assertEqual(events["type"].value_counts().to_dict(), {"earnings": 60, "split": 1, "halt": 1})
        split = events[events["type"] == "split"].iloc[0]
        halt = events[events["type"] == "halt"].iloc[0]
        self.assertEqual((split["ticker_as_traded"], split["split_ratio"]), ("JORV", 2.0))
        self.assertEqual((halt["ticker_as_traded"], halt["halt_minutes"]), ("GALR", 45))
        self.assertTrue(events["source_index"].tolist() == list(range(62)))


class FolderTest(unittest.TestCase):
    def setUp(self):
        self._folder = tempfile.TemporaryDirectory()
        self.folder = Path(self._folder.name)

    def tearDown(self):
        self._folder.cleanup()

    def write_json(self, name, data):
        (self.folder / name).write_text(json.dumps(data), encoding="utf-8")

    def raw_json(self, name):
        return json.loads((config.RAW_DIR / name).read_text(encoding="utf-8"))


class TestTimes(FolderTest):
    def test_duckdbs_automatic_detection_drops_the_offset(self):
        """Why the SQL states its types (decision M2-T5-3): auto-detection keeps the instant but not the zone."""
        found = flatten.connect().sql(
            f"SELECT typeof(created_at) FROM read_json('{config.RAW_DIR.as_posix()}/sim_runs.json') LIMIT 1").fetchone()[0]
        self.assertEqual(found, "TIMESTAMP")

    def test_an_evening_event_keeps_its_local_date(self):
        events = self.raw_json("events.json")
        events["events"][0]["time"] = "2025-01-10T21:30:00-05:00"  # already 11 January in UTC
        self.write_json("events.json", events)
        first = flatten.flatten_table("events", self.folder).iloc[0]
        self.assertEqual(first["event_time_utc"], pd.Timestamp("2025-01-11 02:30", tz="UTC"))
        self.assertEqual(first["event_date"], pd.Timestamp("2025-01-10"))


class TestRulesStopTheFlattening(FolderTest):
    def test_copies_of_a_run_that_differ_in_a_setting_halt(self):
        runs = self.raw_json("sim_runs.json")
        runs[3]["seed"] += 1  # the second RUN-2025B export
        self.write_json("sim_runs.json", runs)
        with self.assertRaisesRegex(flatten.FlattenHalt, "differ in more than created_at: RUN-2025B"):
            flatten.flatten_table("sim_runs", self.folder)

    def test_climate_states_in_another_order_halt(self):
        runs = self.raw_json("sim_runs.json")
        for run in runs:
            run["parameters"]["climate"]["states"] = ["normal", "calm", "stressed"]
        self.write_json("sim_runs.json", runs)
        with self.assertRaisesRegex(flatten.FlattenHalt, "unexpected climate states"):
            flatten.flatten_table("sim_runs", self.folder)

    def test_an_event_with_another_types_details_halts(self):
        events = self.raw_json("events.json")
        events["events"][0]["details"] = {"ratio": "2:1"}  # an earnings event
        self.write_json("events.json", events)
        with self.assertRaisesRegex(flatten.FlattenHalt, "has the details of another type"):
            flatten.flatten_table("events", self.folder)

    def test_an_unknown_change_type_halts(self):
        text = (config.RAW_DIR / "symbol_history.csv").read_text(encoding="utf-8").replace(",sector,", ",industry,")
        (self.folder / "symbol_history.csv").write_text(text, encoding="utf-8")
        with self.assertRaisesRegex(flatten.FlattenHalt, "unknown change type industry"):
            flatten.flatten_table("symbol_history", self.folder)


class TestDoor(FolderTest):
    def test_an_event_quarantined_at_the_door_is_left_out(self):
        for name in flatten.SOURCES.values():
            shutil.copyfile(config.RAW_DIR / name[1], self.folder / name[1])
        refused = readers._quarantine_frame([readers.quarantine_row("events.json", 5, RejectReason.SCHEMA_VIOLATION, "d", {})])
        door = [readers.DoorResult("events.json", readers.QUARANTINE, 62, refused, 0.0)]
        events = flatten.flatten(self.folder, door)["events"]
        self.assertEqual(len(events), 61)
        self.assertNotIn(5, set(events["source_index"]))


if __name__ == "__main__":
    unittest.main()
