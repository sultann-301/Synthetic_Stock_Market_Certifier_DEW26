# MCP server and guard demo (T7)

`server.py` is an MCP server (official Python SDK, stdio) with three read-only tools over the M3 warehouse:
`list_tables`, `describe_table(table)` and `run_query(sql)`. Its instructions carry our business definitions
(a return is `analytics.daily_ohlcv.log_return`, the index is `security_id = 'INDEX'` and stays out of
cross-stock figures, "stressed" is our label in `dw.regime_ours`) and the grain of each main table.

## Three locks

1. **The database** (`reader_role.sql`): the server logs in only as `marketsim_reader`. That role has `USAGE` and
   `SELECT` on `dw`, `analytics`, `stream` and `dashboard`, and nothing else: no temporary tables and no
   `CREATE` on `public`. Its sessions default to `default_transaction_read_only = on` with a 5 s
   `statement_timeout`. Default privileges keep `SELECT` on the tables Spark drops and recreates on every run.
2. **The parser** (`guard.py`): sqlglot, Postgres dialect. A call must hold exactly one statement, and it must be a
   query. The whole tree is walked, so it refuses an insert, update, delete, merge, drop, create, alter,
   truncate, copy, set, transaction or command node. It also refuses `SELECT … INTO`, `FOR UPDATE` and
   side-effect functions such as `set_config`, wherever they sit, including inside a CTE.
3. **The call**: every call runs on a fresh read-only transaction. It checks that it is logged in as
   `marketsim_reader` and not as a superuser, then runs `SET statement_timeout = 5000`. The SQL goes as a
   prepared statement, which PostgreSQL refuses if it holds two commands. At most 200 rows come back, with a note
   when the result was cut, and each value is capped at 300 characters.

Every call goes to `logs/calls.jsonl`, whether it was answered, refused or failed. Each line holds the time,
the tool, the SQL, the status (`ok`, `refused` or `error`), the reason, the rows and the milliseconds.

## Run it

From `M3/`, with the stack up. If the database volume already existed before T7, create the role once (a fresh
volume runs the script by itself, because compose mounts it into the PostgreSQL init folder):

    docker compose exec -T postgres psql -U marketsim -d marketsim -v ON_ERROR_STOP=1 -f - < mcp/reader_role.sql

Then:

    .venv/Scripts/python mcp/guard_demo.py                            # one answer, three refusals, direct writes refused
    .venv/Scripts/python -m unittest discover -s mcp/tests -v         # guard unit tests and server tests
    claude mcp add marketsim -- .venv/Scripts/python mcp/server.py    # or any MCP client, over stdio

On Linux or macOS, use `.venv/bin/python`. Set `MARKETSIM_READER_URL` to use another server; the default is
`postgresql://marketsim_reader:marketsim_reader@127.0.0.1:5436/marketsim`, a local development password like
the rest of the stack's.

## Evidence

`logs/guard_demo.txt` is the demo's output. It shows the good query answered, and three refusals: a `DROP`, two
statements in one call, and a `DELETE` hidden in a CTE. PostgreSQL then refuses the writes sent to it directly
as `marketsim_reader`: SQLSTATE 25006 in the read-only session, then 42501 (permission denied) after the session
switches itself to read-write. The row counts are unchanged afterwards. `logs/calls.jsonl` holds the four calls
the demo logged.
