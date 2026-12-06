"""The M3 market pipeline, built one reviewable stage at a time."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

RUNNER = "exec /opt/marketsim/bin/python -u /work/M3/airflow/run_stage.py"

with DAG(
    dag_id="marketsim_pipeline",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10),
                  "execution_timeout": timedelta(minutes=20), "do_xcom_push": False},
    tags=["M3", "pipeline"],
) as pipeline:
    ingest = BashOperator(task_id="ingest", bash_command=f"{RUNNER} ingest", cwd="/work/M2")
    validate = BashOperator(task_id="validate", bash_command=f"{RUNNER} validate", cwd="/work/M2")
    clean_integrate = BashOperator(task_id="clean_integrate", bash_command=f"{RUNNER} clean_integrate", cwd="/work/M2")
    ingest >> validate >> clean_integrate
