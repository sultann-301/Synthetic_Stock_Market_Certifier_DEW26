"""The server's tools over MCP (in memory), against the running warehouse: answers, the row cap, refusals and
errors, the call log, and the refusal to work as any role but marketsim_reader. Skipped when the warehouse or the
reader role is not there.

    cd M3 && .venv/Scripts/python -m unittest discover -s mcp/tests -v
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

import anyio
import psycopg
from mcp.client.client import Client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import server  # noqa: E402

OWNER_URL = "postgresql://marketsim:marketsim@127.0.0.1:5436/marketsim"


def reader_available() -> bool:
    try:
        with psycopg.connect(server.READER_URL, connect_timeout=3):
            return True
    except psycopg.Error:
        return False


@unittest.skipUnless(reader_available(), "the warehouse or marketsim_reader is not available (see reader_role.sql)")
class ServerTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.log, server.LOG = server.LOG, Path(self.folder.name) / "calls.jsonl"

    def tearDown(self):
        server.LOG = self.log
        self.folder.cleanup()

    def call(self, tool: str, **arguments):
        async def go():
            async with Client(server.mcp) as client:
                return await client.call_tool(tool, arguments)
        result = anyio.run(go)
        return result.is_error, "\n".join(c.text for c in result.content)

    def logged(self) -> list[dict]:
        return [json.loads(line) for line in server.LOG.read_text(encoding="utf-8").splitlines()]

    def test_answers_as_csv_and_logs_it(self):
        failed, text = self.call("run_query", sql="SELECT run_id FROM dw.dim_run ORDER BY run_id")
        self.assertFalse(failed)
        self.assertEqual(text.splitlines(), ["3 rows", "run_id", "RUN-2025A", "RUN-2025B", "RUN-2025C"])
        entry = self.logged()[-1]
        self.assertEqual((entry["tool"], entry["status"], entry["rows"]), ("run_query", "ok", 3))
        self.assertEqual(entry["sql"], "SELECT run_id FROM dw.dim_run ORDER BY run_id")

    def test_cuts_at_the_row_cap_and_says_so(self):
        failed, text = self.call("run_query", sql="SELECT trading_date FROM analytics.daily_ohlcv")
        self.assertFalse(failed)
        self.assertIn(f"cut at the {server.ROW_CAP}-row cap", text.splitlines()[0])
        self.assertEqual(len(text.splitlines()), server.ROW_CAP + 2)  # the note, the header, the rows
        self.assertEqual(self.logged()[-1]["rows"], server.ROW_CAP)

    def test_refusals_are_errors_and_are_logged(self):
        for sql in ["DROP TABLE fact_bar_1m", "SELECT 1; DROP TABLE dw.fact_bar_1m",
                    "WITH d AS (DELETE FROM dw.fact_bar_1m RETURNING *) SELECT count(*) FROM d"]:
            with self.subTest(sql=sql):
                failed, text = self.call("run_query", sql=sql)
                self.assertTrue(failed)
                self.assertIn("Refused:", text)
                self.assertEqual((self.logged()[-1]["status"], self.logged()[-1]["sql"]), ("refused", sql))

    def test_database_errors_are_logged(self):
        failed, text = self.call("run_query", sql="SELECT no_such_column FROM dw.dim_run")
        self.assertTrue(failed)
        self.assertIn('column "no_such_column" does not exist', text)
        self.assertEqual(self.logged()[-1]["status"], "error")

    def test_lists_and_describes_tables(self):
        failed, text = self.call("list_tables")
        self.assertFalse(failed)
        self.assertIn("analytics.daily_ohlcv (table", text)
        self.assertNotIn("public.", text)
        failed, text = self.call("describe_table", table="regime_ours")
        self.assertFalse(failed)
        self.assertIn("Primary key: run_id, trading_date", text)
        self.assertIn("- regime text", text)
        failed, text = self.call("describe_table", table="pg_authid")
        self.assertTrue(failed)

    def test_works_only_as_the_reader_role(self):
        url, server.READER_URL = server.READER_URL, OWNER_URL
        try:
            failed, text = self.call("run_query", sql="SELECT 1")
        finally:
            server.READER_URL = url
        self.assertTrue(failed)
        self.assertIn("connects only as marketsim_reader", text)


if __name__ == "__main__":
    unittest.main()
