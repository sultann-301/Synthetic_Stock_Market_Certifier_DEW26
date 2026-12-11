"""Collect the final evidence (T2) from the running M3 stack into M3/airflow/evidence/final/.

Run on the host from M3/, after the two clean runs and the retry run have finished:

    python airflow/collect_evidence.py t2_clean_1 t2_clean_2 t2_retry

It reads:
- every task try of each run, with its state and try number, from Airflow's API on localhost:8083;
- through `docker compose exec`, the retry run's warehouse_load logs for try 1 (failed on purpose) and try 2 (succeeded);
- the warehouse_load attempt files (17 dw tables' row counts and checksums before and after each try);
- the checks reports of all three runs, which the checks task already copied to evidence/checks/.

Then it writes final_evidence.json: the run-twice comparison and whether the retry left every table equal
to the clean run's. Standard library only.
"""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import urllib.parse
import urllib.request

HERE = Path(__file__).resolve().parent
EVIDENCE = HERE / "evidence"
OUT = EVIDENCE / "final"
DAG = "marketsim_pipeline"
API = "http://localhost:8083/api/v2"


def compose(*args: str, stdin: str = None) -> str:
    result = subprocess.run(["docker", "compose", *args], cwd=HERE.parent, input=stdin, capture_output=True,
                            text=True, encoding="utf-8", errors="replace", check=True)
    return result.stdout


def api(path: str):
    """GET from the local Airflow API (Simple auth with every user an admin, as this coursework stack runs)."""
    with urllib.request.urlopen(f"{API}/{path}", timeout=60) as response:
        return json.load(response)


def tries(run_id: str) -> dict:
    """The run's state and every try of every task, failed tries included, in start order."""
    run_path = f"dags/{DAG}/dagRuns/{urllib.parse.quote(run_id, safe='')}"
    run = api(run_path)
    rows = []
    for task in api(f"{run_path}/taskInstances?limit=100")["task_instances"]:
        for attempt in api(f"{run_path}/taskInstances/{task['task_id']}/tries")["task_instances"]:
            if attempt["try_number"] == 0:  # not started yet
                continue
            rows.append({k: attempt[k] for k in ("task_id", "try_number", "state", "start_date", "end_date")})
    rows.sort(key=lambda r: (r["start_date"] or "", r["try_number"]))
    return {"run_id": run["dag_run_id"], "state": run["state"], "start_date": run["start_date"],
            "end_date": run["end_date"], "task_tries": rows}


def container_file(path: str) -> str:
    return compose("exec", "-T", "airflow-scheduler", "cat", path)


def checks_report(run_id: str) -> dict:
    key = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id)[:80].strip("._") or "run"
    path = EVIDENCE / "checks" / f"{key}_{hashlib.sha256(run_id.encode()).hexdigest()[:8]}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def main(clean_1: str, clean_2: str, retry: str) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    runs = {run: tries(run) for run in (clean_1, clean_2, retry)}

    # The retry run's warehouse_load: both logs and both attempt snapshots.
    folder = hashlib.sha256(retry.encode()).hexdigest()[:16]
    attempts = {}
    for number in (1, 2):
        log = container_file(f"/opt/airflow/logs/dag_id={DAG}/run_id={retry}/task_id=warehouse_load/attempt={number}.log")
        (OUT / f"retry_warehouse_load_try_{number}.log").write_text(log, encoding="utf-8")
        attempts[number] = json.loads(container_file(f"/work/M2/output/warehouse_runs/{folder}/attempt_{number}.json"))
        (OUT / f"retry_warehouse_load_try_{number}.json").write_text(
            json.dumps(attempts[number], indent=2) + "\n", encoding="utf-8")

    second, after_retry = checks_report(clean_2), checks_report(retry)
    clean_dw = {name.split(".", 1)[1]: value for name, value in second["snapshot"].items() if name.startswith("dw.")}
    summary = {
        "dag_id": DAG,
        "runs": {run: {"state": info["state"], "start_date": info["start_date"], "end_date": info["end_date"],
                       "task_tries": info["task_tries"]} for run, info in runs.items()},
        "run_twice": {
            "first_run": clean_1, "second_run": clean_2,
            "second_run_checks": second["status"],
            "compared_with": second["compared_with_run_id"],
            "tables_compared": second["comparison"]["tables_compared"],
            "changed": second["comparison"]["changed"], "missing": second["comparison"]["missing"],
            "added": second["comparison"]["added"],
            "stream_journal": second["comparison"]["journal"],
            "m2_run_twice_test": second["m2_run_twice"],
        },
        "retry": {
            "run": retry,
            "try_1": {"status": attempts[1]["status"], "failure_requested": attempts[1]["failure_requested"],
                      "facts_written_before_failure": attempts[1].get("facts_written"),
                      "rolled_back_to_previous_counts_and_checksums": attempts[1]["rollback_unchanged"]},
            "try_2": {"status": attempts[2]["status"], "failure_requested": attempts[2]["failure_requested"]},
            "dw_after_try_2_equals_clean_run": attempts[2]["after"] == clean_dw,
            "dw_tables": len(clean_dw),
            "checks_after_retry": after_retry["status"],
            "checks_compared_with": after_retry["compared_with_run_id"],
            "checks_tables_compared": after_retry["comparison"]["tables_compared"],
            "checks_changed": after_retry["comparison"]["changed"],
            "row_counts_and_checksums_after_try_2": attempts[2]["after"],
        },
    }
    (OUT / "final_evidence.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in summary["retry"].items() if k != "row_counts_and_checksums_after_try_2"},
                     indent=2, default=str))
    print(json.dumps({k: v for k, v in summary["run_twice"].items() if k != "m2_run_twice_test"}, indent=2))
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    sys.exit(main(*sys.argv[1:]))
