"""First M3 checkpoint: verify service access without loading market data."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="marketsim_readiness",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
    tags=["M3", "setup"],
)
def readiness():
    @task(do_xcom_push=False, execution_timeout=timedelta(seconds=30))
    def postgres_query():
        import os
        import psycopg2

        with psycopg2.connect(os.environ["MARKETSIM_POSTGRES_DSN"], connect_timeout=5) as connection:
            connection.set_session(readonly=True)
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), 1")
                database, result = cursor.fetchone()
                if database != "marketsim" or result != 1:
                    raise RuntimeError(f"Unexpected PostgreSQL response: {database}, {result}")
                print(f"PostgreSQL query succeeded: database={database}, result={result}")

    @task(do_xcom_push=False, execution_timeout=timedelta(seconds=30))
    def service_port(host: str, port: int):
        import socket

        with socket.create_connection((host, port), timeout=5):
            print(f"TCP connection succeeded: {host}:{port}")

    postgres_query() >> service_port.override(task_id="kafka_port")("kafka", 19092) >> service_port.override(
        task_id="spark_port"
    )("spark", 15002)


readiness()
