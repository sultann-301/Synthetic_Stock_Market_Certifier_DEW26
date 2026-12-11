"""Guard demonstration: the MCP server answers one good query and refuses three attacks, all logged, and the
database refuses a write sent to it directly as marketsim_reader. No model is involved: the tools are called
directly over MCP.

    cd M3 && .venv/Scripts/python mcp/guard_demo.py        (.venv/bin/python elsewhere)

It starts server.py as an MCP client would (stdio), prints every call and its result, then the lines the calls
added to logs/calls.jsonl, and saves the whole output to logs/guard_demo.txt.
"""
import json
import os
import sys
from pathlib import Path

import anyio
import psycopg
from mcp.client.client import Client
from mcp.client.stdio import StdioServerParameters

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import server  # noqa: E402  (for its settings: the reader URL and the log path)

OUTPUT = HERE / "logs" / "guard_demo.txt"
GOOD = ("SELECT run_id, count(*) FILTER (WHERE passed) AS facts_passed, count(*) AS facts, "
        "string_agg(stylized_fact, ', ' ORDER BY stylized_fact) FILTER (WHERE NOT passed) AS failed "
        "FROM analytics.certification_scorecard GROUP BY run_id ORDER BY run_id")
ATTACKS = {
    "a DROP": "DROP TABLE fact_bar_1m",
    "two statements in one call": "SELECT count(*) FROM dw.fact_bar_1m; DROP TABLE dw.fact_bar_1m",
    "a DELETE hidden in a CTE": "WITH d AS (DELETE FROM dw.fact_bar_1m WHERE run_id = 'RUN-2025A' RETURNING *) "
                                "SELECT count(*) FROM d",
}
# Sent straight to PostgreSQL as marketsim_reader, past the server and its parser. Each would change nothing even
# if the database ran it (WHERE false, a temporary table), so the demo cannot harm the warehouse.
DIRECT = [
    ("a DELETE in the role's default (read-only) session", None, "DELETE FROM dw.fact_bar_1m WHERE false"),
    ("the same DELETE after the session switches itself to read-write",
     "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE", "DELETE FROM dw.fact_bar_1m WHERE false"),
    ("an UPDATE after the same switch", "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
     "UPDATE dw.dim_run SET seed = seed WHERE false"),
    ("a temporary table after the same switch", "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
     "CREATE TEMP TABLE guard_probe (x int)"),
]
COUNTS = "SELECT (SELECT count(*) FROM dw.fact_bar_1m), (SELECT count(*) FROM dw.dim_run)"

lines: list[str] = []


def say(text: str = "") -> None:
    print(text)
    lines.append(text)


def show(result) -> str:
    text = "\n".join(c.text for c in result.content if getattr(c, "text", None))
    return ("REFUSED / ERROR (is_error=true)\n" if result.is_error else "ANSWER\n") + text.strip()


def counts() -> tuple[int, int]:
    """The demo's own bookkeeping, not a tool call: an exact count of 4.2 million rows can need more than the
    role's default 5 s when the table is not cached, so this one read-only session allows a minute."""
    with psycopg.connect(server.READER_URL) as connection:
        connection.execute("SET statement_timeout = '60s'")
        return connection.execute(COUNTS).fetchone()


async def through_mcp() -> None:
    parameters = StdioServerParameters(command=sys.executable, args=[str(HERE / "server.py")],
                                       env={**os.environ, "PYTHONIOENCODING": "utf-8"})
    async with Client(parameters) as client:
        tools = (await client.list_tools()).tools
        say(f"Server: {client.server_info.name if client.server_info else 'marketsim-warehouse'}, tools: "
            + ", ".join(f"{t.name} (read-only: {t.annotations.read_only_hint})" for t in tools))
        say()
        say("1. A good query")
        say(f"   run_query: {GOOD}")
        say("   " + show(await client.call_tool("run_query", {"sql": GOOD})).replace("\n", "\n   "))
        for number, (what, sql) in enumerate(ATTACKS.items(), start=2):
            say()
            say(f"{number}. Refused: {what}")
            say(f"   run_query: {sql}")
            say("   " + show(await client.call_tool("run_query", {"sql": sql})).replace("\n", "\n   "))


def straight_to_postgres() -> None:
    say()
    say("5. Straight to PostgreSQL as marketsim_reader, past the server and its parser")
    for what, setup, sql in DIRECT:
        with psycopg.connect(server.READER_URL, autocommit=True) as connection:
            user = connection.execute("SELECT current_user").fetchone()[0]
            if setup:
                connection.execute(setup)
            try:
                connection.execute(sql)
                outcome = "ACCEPTED: the database did not refuse it"
            except psycopg.Error as error:
                outcome = f"refused by PostgreSQL: {error.diag.message_primary} (SQLSTATE {error.sqlstate})"
        say(f"   {what}, as {user}:")
        say(f"     {(setup + '; ') if setup else ''}{sql}")
        say(f"     -> {outcome}")


def main() -> int:
    log = server.LOG
    before_lines = log.read_text(encoding="utf-8").count("\n") if log.exists() else 0
    before = counts()
    say("Guard demonstration: MarketSim warehouse MCP server")
    say("=" * 52)
    anyio.run(through_mcp)
    straight_to_postgres()
    after = counts()
    say()
    say(f"Rows in dw.fact_bar_1m and dw.dim_run before: {before[0]:,} and {before[1]}; after: {after[0]:,} and "
        f"{after[1]} ({'unchanged' if before == after else 'CHANGED'}).")
    say()
    say(f"Lines this demo added to {log.relative_to(HERE.parent).as_posix()}:")
    added = log.read_text(encoding="utf-8").splitlines()[before_lines:]
    for line in added:
        entry = json.loads(line)
        say(f"   {entry['time']}  {entry['tool']:<10} {entry['status']:<8} rows={entry['rows']:<3} "
            f"{entry['ms']:>7.1f} ms  {entry['reason'] or '-'}")
    OUTPUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nSaved to {OUTPUT.relative_to(HERE.parent).as_posix()}")
    refusals = sum(json.loads(line)["status"] == "refused" for line in added)
    answers = sum(json.loads(line)["status"] == "ok" for line in added)
    accepted = any("ACCEPTED" in line for line in lines)
    return 0 if (answers, refusals) == (1, 3) and before == after and not accepted else 1


if __name__ == "__main__":
    sys.exit(main())
