"""The M3 market pipeline, built one reviewable stage at a time."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator

RUNNER = "exec /opt/marketsim/bin/python -u /work/M3/airflow/run_stage.py"
PYTHON = "exec /opt/marketsim/bin/python -u -m"

with DAG(
    dag_id="marketsim_pipeline",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"fail_warehouse_once": Param(False, type="boolean",
                                        description="Demonstrate rollback and retry of the first warehouse load attempt")},
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10),
                  "execution_timeout": timedelta(minutes=20), "do_xcom_push": False},
    tags=["M3", "pipeline"],
) as pipeline:
    ingest = BashOperator(task_id="ingest", bash_command=f"{RUNNER} ingest", cwd="/work/M2")
    validate = BashOperator(task_id="validate", bash_command=f"{RUNNER} validate", cwd="/work/M2")
    clean_integrate = BashOperator(task_id="clean_integrate", bash_command=f"{RUNNER} clean_integrate", cwd="/work/M2")
    warehouse_load = BashOperator(
        task_id="warehouse_load", bash_command=f"{RUNNER} warehouse_load", cwd="/work/M2",
        # Either switch fails the first attempt: the run's parameter, or the Airflow Variable FAIL_ONCE
        # (global: while it is true, every run's first warehouse attempt fails; delete it afterwards).
        env={"MARKETSIM_FAIL_WAREHOUSE_ONCE": "{{ (params.fail_warehouse_once or "
                                              "var.value.get('FAIL_ONCE', 'false') | lower in ('true', '1', 'yes'))"
                                              " | lower }}",
             "MARKETSIM_TRY_NUMBER": "{{ ti.try_number }}", "MARKETSIM_RUN_ID": "{{ run_id }}"},
        append_env=True,
    )
    with TaskGroup("stream_analytics", tooltip="Replay market updates, consume them, and run M2 analyses") as stream_analytics:
        create_topics = BashOperator(task_id="create_topics", bash_command=f"{PYTHON} marketsim_m2.stream.topics", cwd="/work/M2")
        replay = BashOperator(task_id="replay", bash_command=f"{RUNNER} stream_replay", cwd="/work/M2")
        consume = BashOperator(task_id="consume", bash_command=f"{RUNNER} stream_consume", cwd="/work/M2")
        prepare = BashOperator(task_id="prepare_analysis", bash_command=f"{RUNNER} prepare_analysis", cwd="/work/M2")
        regimes = BashOperator(task_id="classify_regimes", bash_command=f"{RUNNER} classify_regimes", cwd="/work/M2")
        analyses = BashOperator(task_id="spark_analyses", bash_command=f"{RUNNER} spark_analyses", cwd="/work/M2")
        create_topics >> replay >> consume >> prepare >> regimes >> analyses
    metrics = BashOperator(task_id="metrics", bash_command=f"{RUNNER} metrics", cwd="/work/M2")
    dashboard_prep = BashOperator(
        task_id="dashboard_prep", bash_command=f"{RUNNER} dashboard_prep", cwd="/work/M2",
        env={"MARKETSIM_RUN_ID": "{{ run_id }}"}, append_env=True,
    )
    # Last: M2's run-twice test, then every dw/analytics/stream table compared with the previous successful run.
    checks = BashOperator(
        task_id="checks", bash_command=f"{RUNNER} checks", cwd="/work/M2",
        env={"MARKETSIM_RUN_ID": "{{ run_id }}", "MARKETSIM_TRY_NUMBER": "{{ ti.try_number }}",
             "MARKETSIM_CHECKS_EVIDENCE": "/work/M3/evidence/checks"},
        append_env=True,
    )
    (ingest >> validate >> clean_integrate >> warehouse_load >> stream_analytics >> metrics >> dashboard_prep
     >> checks)
