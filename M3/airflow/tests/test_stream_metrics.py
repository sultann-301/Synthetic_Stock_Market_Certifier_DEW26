"""Exercise the new handoffs; Kafka, Spark and the calculations run in the real DAG."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run_stage as stages
from marketsim_m2 import config, metrics, warehouse
from marketsim_m2.contracts import ContractHalt
from marketsim_m2.stream import consumer


class TestStreamHandoff(unittest.TestCase):
    def test_consumer_retry_accepts_already_committed_replay(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            ends = {"0": 9, "1": 8, "2": 7}
            (output / "stream_replay.json").write_text(json.dumps({"end_offsets": ends}))
            database = MagicMock()
            database.connect.return_value.__enter__.return_value.exec_driver_sql.return_value \
                .mappings.return_value.one.return_value = {"accepted": 5, "rejected": 2, "late_accepted": 1}
            with patch.object(consumer, "run", return_value={"status": "no new replay"}), \
                    patch.object(stages, "_stream_offsets", return_value=ends), \
                    patch.object(warehouse, "engine", return_value=database):
                result = stages.stream_consume(output, output)
            self.assertEqual(result["baseline"]["accepted"], 5)
            self.assertEqual(len(result["modes"]), 2)
            self.assertTrue((output / "stream_consume.json").is_file())

    def test_idle_consumer_cannot_pass_before_this_replays_end(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            (output / "stream_replay.json").write_text(json.dumps({"end_offsets": {"0": 9}}))
            with patch.object(consumer, "run", return_value={"status": "no new replay"}), \
                    patch.object(stages, "_stream_offsets", return_value={"0": 8}):
                with self.assertRaisesRegex(ContractHalt, "did not commit"):
                    stages.stream_consume(output, output)
            self.assertFalse((output / "stream_consume.json").exists())


class TestScoreReuse(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.raw, self.output, self.reference = [root / name for name in ("raw", "output", "reference")]
        for folder in (self.raw, self.output, self.reference, root / "marketsim_m2"):
            folder.mkdir()
        rule = root / "marketsim_m2/regime.py"
        rule.write_text("unchanged rule")
        (self.raw / "regime_labels.csv").write_text("held-out labels")
        for folder in (self.output, self.reference):
            (folder / "regime_ours.csv").write_text("unchanged predictions")
        (self.reference / "regime_score.csv").write_text("original score")
        (self.reference / "regime_confusion.csv").write_text("original confusion")
        record = {field: hashlib.sha256(path.read_bytes()).hexdigest() for field, path in [
            ("labels_sha256", self.raw / "regime_labels.csv"),
            ("our_labels_sha256", self.reference / "regime_ours.csv"), ("rule_code_sha256", rule)]}
        (self.reference / "regime_score_record.json").write_text(json.dumps(record))
        for target, name, value in [(config, "M2_DIR", root), (stages, "REFERENCE_OUTPUT", self.reference)]:
            patcher = patch.object(target, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        for patcher in (patch.object(warehouse, "engine"), patch.object(pd, "read_sql", return_value=pd.DataFrame())):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_reuses_original_score_and_recovers_an_interrupted_copy(self):
        with patch.object(metrics, "main", return_value=0) as calculate:
            stages.metrics(self.raw, self.output)
            before = (self.output / "regime_score_record.json").read_bytes()
            (self.output / "regime_confusion.csv").unlink()
            stages.metrics(self.raw, self.output)
        self.assertEqual(calculate.call_args_list, [unittest.mock.call([]), unittest.mock.call([])])
        self.assertEqual((self.output / "regime_score.csv").read_text(), "original score")
        self.assertEqual((self.output / "regime_confusion.csv").read_text(), "original confusion")
        self.assertEqual((self.output / "regime_score_record.json").read_bytes(), before)

    def test_changed_predictions_stop_before_copy_or_calculation(self):
        (self.output / "regime_ours.csv").write_text("different predictions")
        with patch.object(metrics, "main") as calculate:
            with self.assertRaisesRegex(ContractHalt, "refusing to rescore"):
                stages.metrics(self.raw, self.output)
        calculate.assert_not_called()
        self.assertFalse((self.output / "regime_score.csv").exists())


if __name__ == "__main__":
    unittest.main()
