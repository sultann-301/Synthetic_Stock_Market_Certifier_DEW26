"""T24 orchestration: order, fail-fast behavior and one-time score protection."""
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from marketsim_m2.workflow import STEPS, check_saved_score, run_steps, stream


class WorkflowTests(unittest.TestCase):
    def test_stream_does_not_forward_workflow_cli_arguments_to_producer(self):
        session = {"received": 1813}
        with patch("sys.argv", ["workflow", "stream"]), \
                patch("marketsim_m2.stream.producer.main") as produce, \
                patch("marketsim_m2.stream.consumer.run", side_effect=[
                    session, {"status": "no new replay"}, session, {"status": "no new replay"}]), \
                patch("builtins.print"):
            self.assertEqual(stream(), 0)
        produce.assert_called_once_with([])

    def test_runs_sequentially_and_records_success(self):
        calls = []
        def execute(command, **kwargs):
            calls.append(command)
            self.assertEqual(kwargs["env"]["T14_KAFKA_TEST"], "1")
            self.assertEqual(kwargs["env"]["T15_KAFKA_TEST"], "1")
            return SimpleNamespace(returncode=0)
        with tempfile.TemporaryDirectory() as folder:
            report = Path(folder) / "report.json"
            code = run_steps((("first", "one", ()), ("second", "two", ("--flag",))), report, execute)
            self.assertEqual(code, 0)
            self.assertEqual([call[2:] for call in calls], [["one"], ["two", "--flag"]])
            self.assertEqual(json.loads(report.read_text())["status"], "passed")

    def test_failure_stops_later_steps_and_returns_the_error(self):
        calls = []
        def execute(command, **kwargs):
            calls.append(command)
            return SimpleNamespace(returncode=7)
        with tempfile.TemporaryDirectory() as folder:
            report = Path(folder) / "report.json"
            self.assertEqual(run_steps((("bad", "one", ()), ("never", "two", ())), report, execute), 7)
            self.assertEqual(len(calls), 1)
            saved = json.loads(report.read_text())
            self.assertEqual((saved["status"], saved["current_step"]), ("failed", "bad"))

    def test_dependency_order(self):
        modules = [module for _, module, _ in STEPS]
        self.assertEqual(modules[0], "marketsim_m2.pipeline")
        self.assertLess(modules.index("marketsim_m2.regime"), modules.index("marketsim_m2.spark.run"))
        self.assertLess(modules.index("marketsim_m2.spark.run"), modules.index("marketsim_m2.validate"))
        self.assertLess(STEPS.index(("reuse or create the one regime score", "marketsim_m2.workflow", ("score",))),
                        modules.index("marketsim_m2.metrics"))

    def test_score_is_reused_only_with_matching_fingerprints(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            rule = root / "regime.py"
            self.assertFalse(check_saved_score(root, root, rule))
            (root / "regime_score.csv").write_text("score")
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                check_saved_score(root, root, rule)
            (root / "regime_confusion.csv").write_text("confusion")
            entries = {"labels_sha256": root / "regime_labels.csv", "our_labels_sha256": root / "regime_ours.csv",
                       "rule_code_sha256": rule}
            for path in entries.values():
                path.write_text("unchanged")
            (root / "regime_score_record.json").write_text(json.dumps(
                {field: hashlib.sha256(path.read_bytes()).hexdigest() for field, path in entries.items()}))
            self.assertTrue(check_saved_score(root, root, rule))
            rule.write_text("changed")
            with self.assertRaisesRegex(ValueError, "refusing to rescore"):
                check_saved_score(root, root, rule)


if __name__ == "__main__":
    unittest.main()
