"""The parser check alone, without a database: what it lets through and what it refuses.

    cd M3 && .venv/Scripts/python -m unittest discover -s mcp/tests -v
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import guard  # noqa: E402

ALLOWED = [
    "SELECT 1",
    "select run_id, count(*) from dw.fact_bar_daily group by run_id;",
    "SELECT * FROM analytics.certification_scorecard WHERE passed ORDER BY run_id",
    "WITH s AS (SELECT run_id, avg(log_return) r FROM analytics.daily_ohlcv WHERE NOT is_index GROUP BY 1) "
    "SELECT * FROM s",
    "SELECT run_id FROM dw.dim_run UNION ALL SELECT run_id FROM dw.regime_ours",
    "SELECT ticker FROM dw.dim_symbol WHERE ticker LIKE 'G%' AND company_name <> 'x; DROP TABLE y'",
    "SELECT r.regime, count(*) FILTER (WHERE d.log_return < 0) FROM analytics.daily_ohlcv d "
    "JOIN dw.regime_ours r USING (run_id, trading_date) GROUP BY 1",
    "SELECT * FROM dw.fact_bar_1m LIMIT 5 -- a trailing comment; DROP TABLE x",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY abs_log_return) FROM analytics.daily_ohlcv",
    "SELECT date_trunc('month', trading_date) m, sum(volume) FROM dw.fact_bar_daily GROUP BY 1",
]

REFUSED = {
    "DROP TABLE fact_bar_1m": "DROP",
    "SELECT 1; DELETE FROM dw.fact_bar_1m": "one statement",
    "SELECT 1; SELECT 2": "one statement",
    "WITH d AS (DELETE FROM dw.fact_bar_1m WHERE run_id = 'RUN-2025A' RETURNING *) SELECT count(*) FROM d":
        "DELETE inside the query",
    "WITH u AS (UPDATE dw.dim_run SET seed = 0 RETURNING 1) SELECT * FROM u": "UPDATE inside",
    "WITH i AS (INSERT INTO dw.dim_run (run_id) VALUES ('X') RETURNING 1) SELECT * FROM i": "INSERT inside",
    "INSERT INTO dw.dim_run (run_id) SELECT 'X'": "INSERT",
    "UPDATE dw.dim_run SET seed = 0": "UPDATE",
    "DELETE FROM dw.fact_bar_1m": "DELETE",
    "TRUNCATE dw.fact_bar_1m": "TRUNCATE",
    "CREATE TABLE x AS SELECT 1": "CREATE",
    "ALTER TABLE dw.dim_run ADD COLUMN x int": "ALTER",
    "SELECT * INTO copy_of_runs FROM dw.dim_run": "INTO",
    "SELECT * FROM dw.dim_run FOR UPDATE": "locking read",
    "COPY dw.dim_run TO '/tmp/runs.csv'": "COPY",
    "GRANT SELECT ON dw.dim_run TO PUBLIC": "GRANT",
    "SET statement_timeout = 0": "SET",
    "BEGIN": "transaction",
    "VACUUM dw.fact_bar_1m": "a command",
    "CALL some_procedure()": "a command",
    "DO $$ BEGIN DELETE FROM dw.dim_run; END $$": "a command",
    "EXPLAIN ANALYZE DELETE FROM dw.dim_run": "a command",
    "LOCK TABLE dw.dim_run": "a command",
    "SELECT set_config('default_transaction_read_only', 'off', false)": "set_config",
    "SELECT pg_terminate_backend(1)": "pg_terminate_backend",
    "SELECT pg_read_file('/etc/passwd')": "pg_read_file",
    "SELECT nextval('some_sequence')": "nextval",
    "VALUES (1)": "only a SELECT",
    "": "empty",
    "   ": "empty",
    "SELEC run_id FROM dw.dim_run": "",
}


class GuardTest(unittest.TestCase):
    def test_allows_read_only_queries(self):
        for sql in ALLOWED:
            with self.subTest(sql=sql):
                verdict = guard.check(sql)
                self.assertTrue(verdict.allowed, verdict.reason)

    def test_refuses_writes_anywhere_in_the_tree(self):
        for sql, why in REFUSED.items():
            with self.subTest(sql=sql):
                verdict = guard.check(sql)
                self.assertFalse(verdict.allowed, f"let through: {sql!r}")
                self.assertIn(why, verdict.reason)


if __name__ == "__main__":
    unittest.main()
