"""The PostgreSQL warehouse: the star schema (T7), its loads (T8, T9) and its aggregates (T10).

schema.sql creates every table, key and the reject-reason enum; running it twice changes nothing.
describe() reads back what PostgreSQL holds, from its own catalogue (information_schema), so a
test or a notebook can check the model without trusting the SQL text.
"""
from pathlib import Path

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config
from marketsim_m2.contracts import ContractHalt

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
SCHEMA = "dw"


class WarehouseHalt(ContractHalt):
    """A load into the warehouse broke one of its checks: the load is undone and the pipeline stops."""


def engine() -> sa.Engine:
    """A SQLAlchemy engine for the warehouse, at the address config.py gives for where the code runs."""
    return sa.create_engine(config.POSTGRES_URL)


def create_schema(connectable: sa.Engine | None = None) -> None:
    """Run schema.sql in one transaction: every schema, type and table is created if it does not exist yet."""
    owned = connectable is None
    connectable = connectable or engine()
    try:
        with connectable.begin() as connection:
            connection.exec_driver_sql(SCHEMA_SQL.read_text(encoding="utf-8"))
    finally:
        if owned:
            connectable.dispose()


def _query(connectable, sql: str, **params) -> pd.DataFrame:
    with connectable.connect() as connection:
        return pd.read_sql(sa.text(sql), connection, params=params)


def describe(connectable: sa.Engine, schema: str = SCHEMA) -> dict:
    """What PostgreSQL itself says about the schema: tables (with their grain and row count), columns, keys and links."""
    tables = _query(connectable, """
        SELECT c.relname AS table_name, obj_description(c.oid) AS grain,
               (SELECT count(*) FROM information_schema.columns k
                WHERE k.table_schema = :schema AND k.table_name = c.relname) AS columns
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = :schema AND c.relkind = 'r'
        ORDER BY c.relname""", schema=schema)
    keys = _query(connectable, """
        SELECT tc.table_name, tc.constraint_type,
               string_agg(kcu.column_name, ', ' ORDER BY kcu.ordinal_position) AS columns
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
        WHERE tc.table_schema = :schema AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
        GROUP BY tc.table_name, tc.constraint_type, tc.constraint_name
        ORDER BY tc.table_name, tc.constraint_type""", schema=schema)
    links = _query(connectable, """
        SELECT kcu.table_name, kcu.column_name, ccu.table_name AS references_table,
               ccu.column_name AS references_column
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
        JOIN information_schema.constraint_column_usage ccu
          ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema
        WHERE tc.table_schema = :schema AND tc.constraint_type = 'FOREIGN KEY'
        ORDER BY kcu.table_name, kcu.column_name""", schema=schema)
    reasons = _query(connectable, """
        SELECT e.enumlabel AS reason FROM pg_enum e
        JOIN pg_type t ON t.oid = e.enumtypid JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname = :schema AND t.typname = 'reject_reason' ORDER BY e.enumsortorder""", schema=schema)
    return {"tables": tables, "keys": keys, "links": links, "reject_reasons": reasons["reason"].tolist()}


def row_counts(connectable: sa.Engine, schema: str = SCHEMA) -> pd.Series:
    """Exact row count of every table of the schema."""
    names = describe(connectable, schema)["tables"]["table_name"]
    with connectable.connect() as connection:
        return pd.Series({name: connection.execute(sa.text(f'SELECT count(*) FROM {schema}."{name}"')).scalar()
                          for name in names}, name="rows")
