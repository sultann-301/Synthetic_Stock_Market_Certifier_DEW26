"""The checks stage's decisions, with fake snapshots: no database and no M2 test run here."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import checks
import run_stage as stages
from marketsim_m2.contracts import ContractHalt

PASSED = {"passed": True, "tests_run": 8, "skipped": 0, "failures": 0, "errors": 0,
          "unexpected_successes": 0, "skip_reasons": [], "returncode": 0, "log": "ok\n"}


def snap(journal=None, **changes):
    tables = {"dw.fact_bar_1m": [4240455, "8881331688485262857350"], "analytics.daily_ohlcv": [10926, "-74346"],
              "stream.window_5m": [360, "123"]}
    tables.update(changes)
    return {"tables": {k: v for k, v in tables.items() if v is not None},
            "journal": {"s1": "h1", "s2": "h2"} if journal is None else journal}


class FakeEngine:
    def dispose(self):
        pass


class TestCompare(unittest.TestCase):
    def test_identical_snapshots(self):
        result = checks.compare(snap(), snap())
        self.assertTrue(result["identical"])
        self.assertEqual(result["tables_compared"], 3)

    def test_a_changed_checksum_is_named(self):
        result = checks.compare(snap(), snap(**{"analytics.daily_ohlcv": [10926, "-74347"]}))
        self.assertFalse(result["identical"])
        self.assertEqual(result["changed"], [{"table": "analytics.daily_ohlcv",
                                              "before": [10926, "-74346"], "after": [10926, "-74347"]}])
        self.assertIn("analytics.daily_ohlcv [10926, '-74346'] -> [10926, '-74347']", checks.describe(result))

    def test_a_changed_row_count_fails(self):
        self.assertFalse(checks.compare(snap(), snap(**{"dw.fact_bar_1m": [4240456, "8881331688485262857350"]}))
                         ["identical"])

    def test_missing_and_added_tables_fail(self):
        result = checks.compare(snap(), snap(**{"stream.window_5m": None, "dw.extra": [0, "0"]}))
        self.assertEqual((result["missing"], result["added"]), (["stream.window_5m"], ["dw.extra"]))
        self.assertFalse(result["identical"])

    def test_the_journal_may_grow(self):
        result = checks.compare(snap(), snap(journal={"s1": "h1", "s2": "h2", "s3": "h3", "s4": "h4"}))
        self.assertTrue(result["identical"])
        self.assertEqual((result["journal"]["sessions_before"], result["journal"]["sessions_after"]), (2, 4))

    def test_the_journal_may_not_lose_or_change_a_session(self):
        for journal in ({"s1": "h1"}, {"s1": "h1", "s2": "changed"}):
            with self.subTest(journal=journal):
                result = checks.compare(snap(), snap(journal=journal))
                self.assertFalse(result["identical"])
                self.assertEqual(result["journal"]["earlier_sessions_lost_or_changed"], ["s2"])


class TestBaseline(unittest.TestCase):
    def test_first_run_has_none(self):
        self.assertIsNone(checks.baseline(None, "run-1"))

    def test_a_new_run_compares_with_the_last_success(self):
        state = {"run_id": "run-1", "snapshot": snap(), "previous": None}
        self.assertEqual(checks.baseline(state, "run-2"), {"run_id": "run-1", "snapshot": snap()})

    def test_a_retry_of_the_passed_run_compares_with_what_it_was_compared_with(self):
        earlier = {"run_id": "run-1", "snapshot": snap()}
        self.assertEqual(checks.baseline({"run_id": "run-2", "snapshot": snap(), "previous": earlier}, "run-2"),
                         earlier)


class TestJudge(unittest.TestCase):
    result = {"tests_run": 8, "skipped": 0, "failures": 0, "errors": 0, "unexpected_successes": 0,
              "skip_reasons": []}

    def test_all_passed(self):
        self.assertTrue(checks.judge(self.result, 0, "")["passed"])

    def test_a_skip_is_a_failure(self):
        # needs("postgres") skips the class when PostgreSQL is down; that must not count as proof.
        skipped = dict(self.result, skipped=4, skip_reasons=["postgres does not answer"])
        self.assertFalse(checks.judge(skipped, 0, "")["passed"])

    def test_failures_errors_and_no_result(self):
        self.assertFalse(checks.judge(dict(self.result, failures=1), 1, "")["passed"])
        self.assertFalse(checks.judge(dict(self.result, errors=1), 1, "")["passed"])
        self.assertFalse(checks.judge(dict(self.result, tests_run=0), 0, "")["passed"])
        self.assertFalse(checks.judge(None, -9, "Killed")["passed"])  # e.g. the child was memory-killed


class TestChildProcess(unittest.TestCase):
    def test_the_child_runs_a_test_file_and_reports_skips(self):
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, "test_sample.py").write_text(
                "import unittest\n"
                "class T(unittest.TestCase):\n"
                "    def test_ok(self): pass\n"
                "    @unittest.skip('no database')\n"
                "    def test_skipped(self): pass\n", encoding="utf-8")
            report = checks.run_m2_test(Path(folder), "test_sample")
        self.assertEqual((report["tests_run"], report["skipped"], report["skip_reasons"]), (2, 1, ["no database"]))
        self.assertFalse(report["passed"])
        self.assertIn("test_ok", report["log"])


class TestStage(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name) / "output"
        self.evidence = Path(self.temporary.name) / "evidence"

    def run_checks(self, run_id, snapshots, m2=PASSED, try_number="1"):
        queue = list(snapshots)
        env = {"MARKETSIM_RUN_ID": run_id, "MARKETSIM_TRY_NUMBER": try_number,
               "MARKETSIM_CHECKS_EVIDENCE": str(self.evidence)}
        with patch.dict(os.environ, env):
            return checks.checks(self.output, engine_factory=FakeEngine, m2_runner=lambda _: m2,
                                 take_snapshot=lambda _: queue.pop(0))

    def state(self):
        return json.loads((self.output / "checks" / checks.STATE).read_text())

    def test_first_run_records_the_baseline(self):
        report = self.run_checks("run-1", [snap(), snap()])
        self.assertEqual((report["status"], report["compared_with_run_id"]), ("passed", None))
        self.assertEqual(self.state()["run_id"], "run-1")
        self.assertEqual(len(report["evidence"]), 2)
        saved = json.loads(Path(report["evidence"][0]).read_text())
        self.assertEqual(saved["snapshot"], snap()["tables"])

    def test_an_unchanged_second_run_passes_and_becomes_the_baseline(self):
        self.run_checks("run-1", [snap(), snap()])
        report = self.run_checks("run-2", [snap(), snap(journal={"s1": "h1", "s2": "h2", "s3": "h3"})])
        self.assertEqual((report["status"], report["compared_with_run_id"]), ("passed", "run-1"))
        self.assertTrue(report["comparison"]["identical"])
        self.assertEqual((self.state()["run_id"], self.state()["previous"]["run_id"]), ("run-2", "run-1"))

    def test_drift_fails_and_keeps_the_old_baseline(self):
        self.run_checks("run-1", [snap(), snap()])
        drifted = snap(**{"analytics.daily_ohlcv": [10927, "1"]})
        with self.assertRaisesRegex(ContractHalt, "differs from successful run run-1: analytics.daily_ohlcv"):
            self.run_checks("run-2", [drifted, drifted])
        self.assertEqual(self.state()["run_id"], "run-1")
        failed = json.loads((self.output / "checks" / "runs" / f"{checks.run_key('run-2')}.json").read_text())
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["comparison"]["changed"][0]["table"], "analytics.daily_ohlcv")

    def test_a_skipped_or_failed_m2_test_fails_the_stage(self):
        skipped = dict(PASSED, passed=False, skipped=8, skip_reasons=["postgres does not answer"])
        with self.assertRaisesRegex(ContractHalt, "M2's run-twice test did not pass.*postgres does not answer"):
            self.run_checks("run-1", [snap(), snap()], m2=skipped)
        self.assertFalse((self.output / "checks" / checks.STATE).exists())

    def test_the_m2_test_must_leave_the_warehouse_as_the_dag_left_it(self):
        with self.assertRaisesRegex(ContractHalt, "M2's test loads changed the warehouse: dw.fact_bar_1m"):
            self.run_checks("run-1", [snap(), snap(**{"dw.fact_bar_1m": [1, "1"]})])

    def test_a_retry_of_a_passed_run_still_compares_with_the_run_before(self):
        self.run_checks("run-1", [snap(), snap()])
        self.run_checks("run-2", [snap(), snap()])
        report = self.run_checks("run-2", [snap(), snap()], try_number="2")
        self.assertEqual(report["compared_with_run_id"], "run-1")

    def test_unwritable_evidence_does_not_fail_the_stage(self):
        self.evidence.write_text("a file where the folder should be")
        report = self.run_checks("run-1", [snap(), snap()])
        self.assertEqual((report["status"], report["evidence"]), ("passed", []))

    def test_run_ids_become_safe_file_names(self):
        key = checks.run_key("manual__2026-12-11T10:00:00+00:00/../x")
        self.assertRegex(key, r"^[A-Za-z0-9_.-]+$")
        self.assertNotIn("/", key)
        self.assertNotEqual(checks.run_key("a/b"), checks.run_key("a_b"))

    def test_the_runner_exposes_the_stage(self):
        with patch.object(checks, "checks", return_value={"status": "passed"}) as stage:
            self.assertEqual(stages.main(["checks", "--output-dir", str(self.output)]), 0)
        stage.assert_called_once_with(self.output)


if __name__ == "__main__":
    unittest.main()
