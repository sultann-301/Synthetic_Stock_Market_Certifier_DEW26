"""The parser check every run_query call passes before its SQL reaches PostgreSQL.

A call may hold exactly one statement, and that statement must be a query: SELECT, WITH ... SELECT, or a set
operation (UNION, INTERSECT, EXCEPT) of them. The whole tree is walked, so a write hidden anywhere in it is caught:
a DELETE inside a CTE, SELECT ... INTO (which creates a table), FOR UPDATE (which locks rows), or a call to a
function with side effects. sqlglot parses statements it cannot model (VACUUM, CALL, DO, EXPLAIN ANALYZE, LOCK)
as Command nodes, and those are refused too.

This is the second of three locks. The first is the database role (reader_role.sql: SELECT grants only, read-only
transactions); the third is that the server opens every call as a read-only transaction and sends the SQL as a
prepared statement, which PostgreSQL refuses to run if it holds more than one command.
"""
import logging
from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

# sqlglot logs a warning for every statement it falls back to parsing as a Command; the verdict says it instead.
logging.getLogger("sqlglot").setLevel(logging.ERROR)

# Nodes that write, change the schema, change the session or run something the parser cannot see into.
FORBIDDEN = {
    exp.Insert: "INSERT", exp.Update: "UPDATE", exp.Delete: "DELETE", exp.Merge: "MERGE",
    exp.Drop: "DROP", exp.Create: "CREATE", exp.Alter: "ALTER", exp.TruncateTable: "TRUNCATE",
    exp.Copy: "COPY", exp.Command: "a command", exp.Set: "SET", exp.Transaction: "a transaction statement",
    exp.Commit: "COMMIT", exp.Rollback: "ROLLBACK", exp.Grant: "GRANT", exp.Revoke: "REVOKE",
    exp.Into: "SELECT ... INTO (it creates a table)", exp.Lock: "a locking read (FOR UPDATE or FOR SHARE)",
    exp.Use: "USE", exp.Pragma: "PRAGMA", exp.LoadData: "LOAD", exp.Analyze: "ANALYZE", exp.Comment: "COMMENT",
    exp.Refresh: "REFRESH", exp.Cache: "CACHE", exp.Uncache: "UNCACHE", exp.Kill: "KILL", exp.Execute: "EXECUTE",
    exp.Declare: "DECLARE",
}
# Functions a SELECT can call that change state outside the query, or read the server's files.
FORBIDDEN_FUNCTIONS = {
    "set_config", "nextval", "setval", "pg_advisory_lock", "pg_advisory_xact_lock", "pg_try_advisory_lock",
    "pg_try_advisory_xact_lock", "pg_advisory_lock_shared", "pg_terminate_backend", "pg_cancel_backend",
    "pg_reload_conf", "pg_rotate_logfile", "pg_read_file", "pg_read_binary_file", "pg_ls_dir", "pg_stat_file",
    "lo_import", "lo_export", "lo_unlink", "lo_create", "dblink", "dblink_exec", "pg_notify", "txid_current",
    "pg_switch_wal", "pg_create_restore_point", "pg_promote",
}


@dataclass(frozen=True)
class Verdict:
    allowed: bool
    reason: str = ""


def _function_name(node: exp.Func) -> str:
    return (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()


def check(sql: str) -> Verdict:
    """Allowed only for one read-only query; otherwise the reason it is refused."""
    if not sql or not sql.strip():
        return Verdict(False, "the SQL is empty")
    try:
        statements = [tree for tree in sqlglot.parse(sql, read="postgres") if tree is not None]
    except SqlglotError as error:
        first = str(error).strip().splitlines()[0] if str(error).strip() else type(error).__name__
        return Verdict(False, f"the SQL could not be parsed as PostgreSQL ({first[:160]})")
    if len(statements) != 1:
        return Verdict(False, f"one statement per call is allowed, and this holds {len(statements)}")
    tree = statements[0]
    for node in tree.walk():
        for kind, name in FORBIDDEN.items():
            if isinstance(node, kind):
                where = "" if node is tree else " inside the query"
                return Verdict(False, f"{name}{where} is not allowed: only a read-only SELECT may run")
        if isinstance(node, exp.Func) and _function_name(node) in FORBIDDEN_FUNCTIONS:
            return Verdict(False, f"the function {_function_name(node)}() has side effects and is not allowed")
    if not isinstance(tree, exp.Query):
        return Verdict(False, f"only a SELECT may run, and this is {type(tree).__name__.upper()}")
    return Verdict(True)
