"""The dashboard's only way to the warehouse: one cached, read-only connection and one cached query helper.

Every query goes through query() with bound parameters (:name placeholders); no value is ever formatted into
SQL text. The connection is read-only at the database: each session starts with
default_transaction_read_only = on, so a write fails in PostgreSQL even if one slipped into a query.
"""
import os

import pandas as pd
import sqlalchemy as sa
import streamlit as st

# M3's warehouse as docker-compose.yml publishes it on the host. Inside Compose, or against M2's own warehouse
# (127.0.0.1:5435), set MARKETSIM_POSTGRES_URL instead.
DEFAULT_URL = "postgresql+psycopg://marketsim:marketsim@127.0.0.1:5436/marketsim"
STATEMENT_TIMEOUT_MS = 15_000


def url() -> str:
    return os.environ.get("MARKETSIM_POSTGRES_URL", DEFAULT_URL)


@st.cache_resource
def engine() -> sa.Engine:
    """One engine per app process; every session it opens is read-only and time-limited."""
    return sa.create_engine(url(), pool_pre_ping=True, connect_args={
        "options": f"-c default_transaction_read_only=on -c statement_timeout={STATEMENT_TIMEOUT_MS}",
        "application_name": "marketsim_dashboard"})


@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    """Run one SELECT with bound parameters; results are cached for ten minutes per (sql, params)."""
    with engine().connect() as connection:
        return pd.read_sql(sa.text(sql), connection, params=params or {})


def data_as_of():
    """The last successful dashboard_prep refresh, or None before the first one (or on M2's warehouse,
    which has no dashboard schema). Never cached: one cheap row, so a finished DAG run shows at once."""
    with engine().connect() as connection:
        if connection.exec_driver_sql("SELECT to_regclass('dashboard.refresh_status')").scalar() is None:
            return None
        row = connection.exec_driver_sql(
            "SELECT data_as_of, dag_run_id FROM dashboard.refresh_status WHERE singleton").mappings().first()
    if row is None:
        return None
    return {"data_as_of": pd.Timestamp(row["data_as_of"]), "dag_run_id": row["dag_run_id"]}


def pipeline_loaded() -> bool:
    """Whether the pipeline has loaded the warehouse far enough for the pages: the runs, and the certification
    scorecard. False on a fresh stack before its first DAG run. Never cached, like data_as_of()."""
    with engine().connect() as connection:
        present = connection.exec_driver_sql(
            "SELECT to_regclass('dw.dim_run') IS NOT NULL "
            "AND to_regclass('analytics.certification_scorecard') IS NOT NULL").scalar()
        return bool(present) and connection.exec_driver_sql("SELECT EXISTS (SELECT 1 FROM dw.dim_run)").scalar()


def reachable() -> str | None:
    """None when the warehouse answers, otherwise the reason it does not."""
    try:
        with engine().connect() as connection:
            connection.exec_driver_sql("SELECT 1")
    except sa.exc.SQLAlchemyError as error:
        return str(error.orig if getattr(error, "orig", None) else error).strip().splitlines()[0]
    return None
