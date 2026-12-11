-- marketsim_reader: the only login the MCP server uses. It may read the four warehouse schemas and nothing else,
-- and every transaction it opens is read-only, so the database itself refuses a write whatever SQL reaches it.
--
-- Run it as the warehouse owner (marketsim), after or before the pipeline's first run; running it again changes
-- nothing. A fresh M3 stack runs it on its own (docker-compose.yml mounts it into the PostgreSQL init folder).
-- On a stack that already has data, from M3/:
--     docker compose exec -T postgres psql -U marketsim -d marketsim -v ON_ERROR_STOP=1 -f - < mcp/reader_role.sql
--
-- The password is a local-development one, like the rest of the stack's; the server reads its URL from
-- MARKETSIM_READER_URL.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'marketsim_reader') THEN
        CREATE ROLE marketsim_reader LOGIN PASSWORD 'marketsim_reader';
    END IF;
END
$$;

-- No power beyond logging in, and every session starts read-only with a time limit.
ALTER ROLE marketsim_reader NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS
    CONNECTION LIMIT 10;
ALTER ROLE marketsim_reader SET default_transaction_read_only = on;
ALTER ROLE marketsim_reader SET statement_timeout = '5s';
ALTER ROLE marketsim_reader SET idle_in_transaction_session_timeout = '30s';

-- PostgreSQL lets every role make temporary tables by default; take that away, and allow this role to connect.
DO $$
BEGIN
    EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO marketsim_reader', current_database());
END
$$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- The pipeline creates these schemas too (IF NOT EXISTS); creating them here lets the grants below run on an
-- empty database.
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS stream;
CREATE SCHEMA IF NOT EXISTS dashboard;

-- USAGE to see into each schema, SELECT on what is there now...
GRANT USAGE ON SCHEMA dw, analytics, stream, dashboard TO marketsim_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dw, analytics, stream, dashboard TO marketsim_reader;
-- ...and on every table the owner creates later. Spark rewrites the analytics tables with JDBC "overwrite", which
-- drops and recreates them on every run, so a plain GRANT alone would be lost after the next run.
ALTER DEFAULT PRIVILEGES IN SCHEMA dw, analytics, stream, dashboard GRANT SELECT ON TABLES TO marketsim_reader;
