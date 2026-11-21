"""T16: one place to reach Spark and the data it reads.

Spark runs in its own container (a Spark Connect server, T1). Python, in the workbench or a notebook,
only builds a plan and sends it; the server reads the files and the database itself, by the names they
have inside the stack:

- the bars from the partitioned Parquet lake of T11, M2/data/lake/canonical_bars, which the Spark
  container sees at /opt/m2/data/lake/canonical_bars (one folder per run, decision M2-T11-6);
- the dimensions, and the rejected records, from PostgreSQL over JDBC (postgres:5432, T8 and T9).

    from marketsim_m2.spark import session
    spark = session.get_spark()
    bars = session.read_bars(spark)              # 4,240,455 rows, run_id from the folder names
    dims = session.read_dimensions(spark)        # {"dim_symbol": DataFrame, ...}

Decisions M2-T16-1 and M2-T16-2.
"""
from marketsim_m2 import config

LAKE = f"{config.SPARK_DATA_DIR}/lake/canonical_bars"  # M2/data/lake/canonical_bars, as Spark sees it
BAR_ROWS = 4_240_455  # the curated bars (T4), every one in the lake (T11)

# Each dimension as Spark reads it: a query PostgreSQL runs, not a table name, so the columns Spark has no
# type for are sent as text. PostgreSQL's `time` (a wall-clock time without a date) would otherwise arrive as
# a timestamp on 1 January 1970, which is not what the column means (decision M2-T16-2).
DIMENSIONS = {
    "dim_run": "SELECT * FROM dw.dim_run",
    "dim_symbol": "SELECT * FROM dw.dim_symbol",
    "symbol_history": "SELECT * FROM dw.symbol_history",
    "symbol_version": "SELECT * FROM dw.symbol_version",
    "dim_date": (
        "SELECT date, is_trading_day, session_open_local::text AS session_open_local, "
        "session_close_local::text AS session_close_local, session_minutes, is_early_close, note, "
        "in_batch_window, trading_day_number, year, quarter, month, month_name, iso_week, iso_weekday, day_name "
        "FROM dw.dim_date"
    ),
    "dim_time": (
        "SELECT minute_of_session, clock_time_local::text AS clock_time_local, hour, minute, "
        "minutes_to_normal_close, band_normal_day FROM dw.dim_time"
    ),
}
# The rejected records without their payloads, which no Spark analysis reads; the reason is the PostgreSQL ENUM
# dw.reject_reason (decision M2-T7-7), sent as its text.
REJECTS = (
    "SELECT source_file, source_row, reject_reason::text AS reject_reason, run_id, ticker "
    "FROM dw.fact_rejected_record"
)


def get_spark():
    """A session on the Spark Connect server (sc://spark:15002 in the workbench, sc://127.0.0.1:15003 outside)."""
    from pyspark.sql import SparkSession

    return SparkSession.builder.remote(config.SPARK_REMOTE).getOrCreate()


def read_bars(spark):
    """The curated bars from the lake; run_id comes back from the folder names (run_id=RUN-2025A/...)."""
    return spark.read.parquet(LAKE)


def read_query(spark, sql: str):
    """Any SELECT, run by PostgreSQL and read by Spark over JDBC."""
    return spark.read.jdbc(config.SPARK_JDBC_URL, f"({sql}) AS q", properties=config.SPARK_JDBC_PROPERTIES)


def read_dimensions(spark) -> dict:
    """Every dimension of the star (T7, T8), by name."""
    return {name: read_query(spark, sql) for name, sql in DIMENSIONS.items()}


def read_rejects(spark):
    """dw.fact_rejected_record: one row per refused record, with its single reason (T9, T13)."""
    return read_query(spark, REJECTS)
