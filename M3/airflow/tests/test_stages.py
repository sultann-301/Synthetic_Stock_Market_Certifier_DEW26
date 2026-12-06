"""Small copies of the supplied inputs exercise real M2 readers and M3 file handoffs."""
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run_stage as stages
from marketsim_m2 import catalog, config
from marketsim_m2.contracts import ContractHalt


class TestStages(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.raw = Path(self.temporary.name) / "raw"
        self.output = Path(self.temporary.name) / "output"
        self.raw.mkdir()
        for name in config.RAW_FILES:
            if name == "bars_1m.parquet":
                batch = next(pq.ParquetFile(config.RAW_DIR / name).iter_batches(batch_size=3))
                pq.write_table(pa.Table.from_batches([batch]), self.raw / name)
            else:
                shutil.copyfile(config.RAW_DIR / name, self.raw / name)
        vendor = self.raw / "vendor_daily.csv"
        vendor.write_text("\n".join(vendor.read_text().splitlines()[:2]) + "\n", encoding="utf-8")
        self.write_hashes()

    def write_hashes(self):
        (self.raw / "SHA256SUMS").write_text("".join(
            f"{catalog.sha256(self.raw / name)} *{name}\n" for name in config.RAW_FILES), encoding="utf-8")

    def run_both(self):
        stages.ingest(self.raw, self.output)
        return stages.validate(self.raw, self.output)

    def test_persisted_handoff_and_rerun_are_identical(self):
        summary = self.run_both()
        self.assertEqual((summary["files"], summary["records"], summary["quarantined"]), (7, 233, 0))
        self.assertEqual(len(catalog.read_catalog(self.output / stages.CATALOG)), 9)
        self.assertEqual(len(pd.read_csv(self.output / stages.REPORT)), 7)
        self.assertTrue(pd.read_parquet(self.output / stages.QUARANTINE).empty)
        names = (stages.CATALOG, stages.REPORT, stages.QUARANTINE, stages.COMPLETE)
        before = {name: (self.output / name).read_bytes() for name in names}
        with patch("marketsim_m2.catalog.datetime") as clock:
            clock.now.return_value.strftime.return_value = "2099-01-01T00:00:00Z"
            self.run_both()
        self.assertEqual(before, {name: (self.output / name).read_bytes() for name in names})
        marker = json.loads((self.output / stages.COMPLETE).read_text())
        for name, field in [(stages.CATALOG, "source_catalog_sha256"),
                            (stages.REPORT, "validation_report_sha256"),
                            (stages.QUARANTINE, "quarantine_sha256")]:
            self.assertEqual(marker[field], catalog.sha256(self.output / name))

    def test_validate_requires_ingest(self):
        with self.assertRaisesRegex(ContractHalt, "Run ingest first"):
            stages.validate(self.raw, self.output)

    def test_warehouse_readback_releases_full_input_and_reads_one_run_at_a_time(self):
        from marketsim_m2.warehouse import load

        folder = Path(self.temporary.name) / "data/curated/pack"
        folder.mkdir(parents=True)
        bars = pd.DataFrame({"run_id": ["A", "A", "B", "B"], "n": [1, 2, 3, 4]})
        bars.to_parquet(folder / "canonical_bars.parquet", index=False)
        facts, curated, seen = {"fact_bar_1m": bars}, {"canonical_bars": bars}, []

        def check_partition(connection, current, references):
            self.assertNotIn("canonical_bars", references)
            self.assertEqual(len(current["fact_bar_1m"]), 2)
            seen.append(current["fact_bar_1m"]["run_id"].unique().tolist())
            return pd.DataFrame({"table": ["fact_bar_1m"], "identical": [True]})

        with patch.object(config, "DATA_DIR", folder.parents[1]), \
                patch.object(load, "check_facts", side_effect=check_partition):
            report = stages._check_loaded_facts(None, facts, curated)
        self.assertEqual(seen, [["A"], ["B"]])
        self.assertEqual(report["bar_run_checked"].tolist(), ["A", "B"])
        self.assertNotIn("fact_bar_1m", facts)

    def test_cli_failure_has_a_nonzero_exit_for_airflow(self):
        result = subprocess.run([sys.executable, stages.__file__, "validate", "--raw-dir", str(self.raw),
                                 "--output-dir", str(self.output)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("validate failed: Run ingest first", result.stderr)

    def test_missing_or_changed_inputs_fail_ingest(self):
        self.run_both()
        saved = (self.output / stages.CATALOG).read_bytes()
        (self.raw / "symbols.csv").write_text("changed", encoding="utf-8")
        with self.assertRaisesRegex(ContractHalt, "differ from SHA256SUMS"):
            stages.ingest(self.raw, self.output)
        self.assertEqual(saved, (self.output / stages.CATALOG).read_bytes())
        self.assertFalse((self.output / stages.COMPLETE).exists())
        (self.raw / "symbols.csv").unlink()
        with self.assertRaisesRegex(ContractHalt, "missing.*symbols.csv"):
            stages.ingest(self.raw, self.output)

    def test_missing_fingerprint_is_not_silently_accepted(self):
        (self.raw / "SHA256SUMS").unlink()
        with self.assertRaisesRegex(ContractHalt, "missing fingerprints"):
            stages.ingest(self.raw, self.output)

    def test_changed_input_after_ingest_invalidates_previous_success(self):
        self.run_both()
        vendor = self.raw / "vendor_daily.csv"
        vendor.write_text(vendor.read_text() + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ContractHalt, "changed since ingest: vendor_daily.csv"):
            stages.validate(self.raw, self.output)
        self.assertFalse((self.output / stages.COMPLETE).exists())

    def test_bad_record_is_quarantined_with_original_payload_and_position(self):
        vendor = self.raw / "vendor_daily.csv"
        rows = list(csv.reader(vendor.read_text().splitlines()))
        bad = rows[1].copy()
        bad[-1] = "not-a-number"
        with vendor.open("w", newline="", encoding="utf-8") as target:
            csv.writer(target).writerows([*rows, bad])
        self.write_hashes()
        summary = self.run_both()
        self.assertEqual((summary["records"], summary["passed"], summary["quarantined"]), (234, 233, 1))
        rejected = pd.read_parquet(self.output / stages.QUARANTINE).iloc[0]
        self.assertEqual((rejected.source_file, rejected.source_row, rejected.reject_reason),
                         ("vendor_daily.csv", 1, "SCHEMA_VIOLATION"))
        self.assertEqual(json.loads(rejected.raw_payload)["volume"], "not-a-number")
        restored = stages.load_validation(self.raw, self.output)
        vendor_result = next(r for r in restored["door_results"] if r.source_file == "vendor_daily.csv")
        self.assertEqual((vendor_result.records, vendor_result.passed), (2, 1))
        self.assertEqual(vendor_result.quarantine["source_row"].tolist(), [1])

    def test_cleaning_requires_a_complete_unchanged_validation(self):
        stages.ingest(self.raw, self.output)
        with self.assertRaisesRegex(ContractHalt, "Run validate successfully first"):
            stages.clean_integrate(self.raw, self.output)
        self.run_both()
        report = self.output / stages.REPORT
        report.write_text(report.read_text() + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ContractHalt, "Validation output changed: validation_report.csv"):
            stages.clean_integrate(self.raw, self.output)

    def test_broken_reference_file_stops_validation_without_publishing(self):
        calendar = self.raw / "exchange_calendar.csv"
        rows = list(csv.reader(calendar.read_text().splitlines()))
        rows[1][0] = "2025-02-30"
        with calendar.open("w", newline="", encoding="utf-8") as target:
            csv.writer(target).writerows(rows)
        self.write_hashes()
        stages.ingest(self.raw, self.output)
        with self.assertRaisesRegex(ContractHalt, "exchange_calendar.csv"):
            stages.validate(self.raw, self.output)
        self.assertFalse((self.output / stages.REPORT).exists())
        self.assertFalse((self.output / stages.COMPLETE).exists())

    def test_missing_bar_column_stops_validation_without_publishing(self):
        bars = self.raw / "bars_1m.parquet"
        pq.write_table(pq.read_table(bars).drop_columns(["close"]), bars)
        self.write_hashes()
        stages.ingest(self.raw, self.output)
        with self.assertRaisesRegex(ContractHalt, "close"):
            stages.validate(self.raw, self.output)
        self.assertFalse((self.output / stages.REPORT).exists())
        self.assertFalse((self.output / stages.COMPLETE).exists())

    def test_record_count_mismatch_stops_publication(self):
        stages.ingest(self.raw, self.output)
        saved = self.output / stages.CATALOG
        table = catalog.read_catalog(saved)
        table.loc[table.source_file == "bars_1m.parquet", "row_count"] += 1
        catalog.write_catalog(table, saved)
        with self.assertRaisesRegex(ContractHalt, "counted different numbers"):
            stages.validate(self.raw, self.output)
        self.assertFalse((self.output / stages.REPORT).exists())
        self.assertFalse((self.output / stages.COMPLETE).exists())

    def test_failed_publication_never_leaves_a_success_marker(self):
        self.run_both()
        replace = stages.os.replace

        def fail_quarantine(source, target):
            if Path(target).name == stages.QUARANTINE:
                raise OSError("simulated output failure")
            replace(source, target)

        with patch.object(stages.os, "replace", side_effect=fail_quarantine):
            with self.assertRaisesRegex(OSError, "simulated output failure"):
                stages.validate(self.raw, self.output)
        self.assertFalse((self.output / stages.COMPLETE).exists())


if __name__ == "__main__":
    unittest.main()
