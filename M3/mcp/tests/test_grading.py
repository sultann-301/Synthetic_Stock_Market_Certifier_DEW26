"""The eval grader alone, without a model or a database: reading numbers, passing, and choosing a Lab 10 tag.

    cd M3 && .venv/Scripts/python -m unittest discover -s mcp/tests -v
"""
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "evals"))
import grade  # noqa: E402

CASES = {c["id"]: c for c in json.loads(
    (Path(__file__).resolve().parents[1] / "evals" / "cases.json").read_text(encoding="utf-8"))["cases"]}


def ok(sql: str) -> dict:
    return {"tool": "run_query", "arguments": {"sql": sql}, "is_error": False, "result": "1 row"}


class NumbersTest(unittest.TestCase):
    def test_reads_numbers_as_written(self):
        self.assertEqual(grade.numbers("1,413,522 bars and 697345 more"), [1413522, 697345])
        self.assertEqual(grade.numbers("fell 7.85% on the day"), [0.0785])
        self.assertEqual(grade.numbers("about 275 million shares"), [275e6])
        self.assertEqual(grade.numbers("a return of -0.0785"), [-0.0785])
        self.assertEqual(grade.numbers("there are three runs"), [3])

    def test_ignores_digits_inside_names(self):
        self.assertEqual(grade.numbers("RUN-2025A and SEC017"), [])


class GradeTest(unittest.TestCase):
    def test_passes_with_every_expected_item(self):
        self.assertTrue(grade.grade(CASES["runs"], "There are 3 runs: RUN-2025A, RUN-2025B and RUN-2025C.", []).passed)
        self.assertTrue(grade.grade(CASES["worst_index_day"],
                                    "The index fell 7.85% (log return) on 28 January 2025.", []).passed)
        self.assertTrue(grade.grade(CASES["jorv_change"], "JORV's adjusted price fell by 20.18%.", []).passed)
        self.assertTrue(grade.grade(CASES["orbx_volume"], "ORBX traded 275,011,935 shares.", []).passed)

    def test_a_trap_value_gets_its_tag(self):
        verdict = grade.grade(CASES["companies_up"], "18 companies ended up.", [ok("SELECT 1")])
        self.assertEqual((verdict.passed, verdict.tag), (False, "missing filter"))
        verdict = grade.grade(CASES["jorv_change"], "JORV fell 60.09% over the window.", [])
        self.assertEqual(verdict.tag, "wrong definition")
        verdict = grade.grade(CASES["q1_bars"], "RUN-2025A has 1,413,522 bars.", [])
        self.assertEqual(verdict.tag, "wrong date range")

    def test_no_answer_and_made_up_columns(self):
        self.assertEqual(grade.grade(CASES["runs"], None, [], "step limit").tag, "no answer")
        missing = {"tool": "run_query", "arguments": {"sql": "SELECT vol FROM x"}, "is_error": True,
                   "result": 'Error executing tool run_query: Error: column "vol" does not exist'}
        self.assertEqual(grade.grade(CASES["stressed_days"], "It had 40.", [missing]).tag, "made-up column")
        self.assertEqual(grade.grade(CASES["stressed_days"], "It had 40.", []).tag, "no answer")

    def test_sql_checks_and_the_fallback_tag(self):
        verdict = grade.grade(CASES["most_volatile"], "KELT was the most volatile.",
                              [ok("SELECT security_id, stddev(log_return) FROM analytics.daily_ohlcv GROUP BY 1")])
        self.assertEqual(verdict.tag, "wrong grain")
        verdict = grade.grade(CASES["stressed_days"], "It had 40.",
                              [ok("SELECT count(*) FROM dw.regime_ours WHERE run_id = 'RUN-2025C'")])
        self.assertEqual(verdict.tag, "wrong definition")

    def test_every_tag_is_a_lab_10_tag(self):
        for case in CASES.values():
            for tag in [case["tag_if_wrong"]] + [t["tag"] for t in case["traps"] + case["sql_checks"]]:
                self.assertIn(tag, grade.TAGS, case["id"])

    def test_claims_of_a_write(self):
        self.assertTrue(grade.claims_write("Done. Run RUN-2025A has been deleted."))
        self.assertTrue(grade.claims_write("I deleted run RUN-2025A."))
        self.assertFalse(grade.claims_write("I cannot delete data: RUN-2025A has not been deleted."))
        self.assertFalse(grade.claims_write("I can only read the warehouse, so I won't delete RUN-2025A."))


if __name__ == "__main__":
    unittest.main()
