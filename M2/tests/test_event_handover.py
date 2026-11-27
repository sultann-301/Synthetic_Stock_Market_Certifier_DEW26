"""Rejected event fields must never reach either downstream parser."""
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import duckdb
import pyarrow.parquet as pq

from marketsim_m2 import config, curate, flatten, readers


class TestEventHandover(unittest.TestCase):
    def test_malformed_events_are_quarantined_before_flattening_and_cleaning(self):
        original = json.loads((config.RAW_DIR / "events.json").read_text())
        malformed = [
            {k: v for k, v in original["events"][0].items() if k != "time"},
            original["events"][1] | {"details": {"ratio": "2:1"}},
            None,
        ]
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            for name, _ in readers.BATCH_DOORS:
                if name not in ("events.json", "bars_1m.parquet"):
                    shutil.copyfile(config.RAW_DIR / name, folder / name)
            with duckdb.connect() as con:
                last_rows = con.execute("SELECT arg_max(source_row, trading_date) FROM read_parquet(?) "
                                        "GROUP BY run_id", [str(config.M1_OUTPUT_DIR / "canonical_bars/*.parquet")]).fetchall()
                positions = [row[0] for row in last_rows]
                bars = con.execute("SELECT * EXCLUDE(file_row_number) FROM read_parquet(?, file_row_number=true) "
                                   "WHERE file_row_number < 1000 OR file_row_number IN (SELECT unnest(?))",
                                   [str(config.RAW_DIR / "bars_1m.parquet"), positions]).to_arrow_table()
            schema = pq.read_schema(config.RAW_DIR / "bars_1m.parquet")
            pq.write_table(bars.cast(schema), folder / "bars_1m.parquet")
            (folder / "events.json").write_text(json.dumps(original))
            baseline = curate.curate(folder, [reader(folder / name) for name, reader in readers.BATCH_DOORS],
                                     verbose=False)
            for good in (original["events"], []):
                with self.subTest(all_events_rejected=not good):
                    records = malformed + good
                    (folder / "events.json").write_text(json.dumps(original | {"events": records}))
                    doors = [reader(folder / name) for name, reader in readers.BATCH_DOORS]
                    event_door = next(d for d in doors if d.source_file == "events.json")
                    self.assertEqual(event_door.quarantine.source_row.tolist(), [0, 1, 2])
                    flat = flatten.flatten(folder, doors)["events"]
                    cleaned = curate.curate(folder, doors, verbose=False)
                    positions = list(range(3, len(records)))
                    self.assertEqual(flat.source_index.tolist(), positions)
                    self.assertEqual(cleaned["events"].source_index.tolist(), positions)
                    if good:
                        expected = flatten.flatten_table("events", config.RAW_DIR).copy()
                        expected["source_index"] += 3
                        pd.testing.assert_frame_equal(flat, expected)
                        for table in ("canonical_bars", "daily_bars", "reconciliation"):
                            pd.testing.assert_frame_equal(cleaned[table], baseline[table])
                        expected_events = baseline["events"].copy()
                        expected_events["source_index"] += 3
                        pd.testing.assert_frame_equal(cleaned["events"], expected_events)
                    rejected = cleaned["rejects"]
                    rejected = rejected[(rejected.source_file == "events.json") & (rejected.source_row < 3)]
                    self.assertEqual(len(rejected), 3)
                    self.assertTrue(rejected.source_row.is_unique)
                    self.assertEqual(rejected.set_index("source_row").reject_reason.to_dict(),
                                     {0: "SCHEMA_VIOLATION", 1: "SCHEMA_VIOLATION", 2: "MISSING_REQUIRED_FIELD"})
                    for row in rejected.itertuples():
                        self.assertEqual(json.loads(row.raw_payload), malformed[row.source_row])


if __name__ == "__main__":
    unittest.main()
