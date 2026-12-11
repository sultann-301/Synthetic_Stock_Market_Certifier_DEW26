"""The DAG's last task: M2's run-twice test, then a whole-warehouse comparison with the previous successful run.

1. Snapshot every table in dw, analytics and stream: (row count, checksum), with M2's checksum expression.
2. Run M2's run-twice test file, tests/test_idempotent_load.py, unchanged, in a child process. A skip is a failure.
3. Snapshot again: the test's own loads must have left every table as the DAG left it.
4. Compare with the snapshot of the previous successful run, and fail on any difference.

Left out of the comparison:
- dashboard.refresh_status, which advances on every run (it is not in these schemas anyway);
- stream.completed_session, M2's Kafka recovery journal: each replay adds one session per consumer group, keyed
  by that replay's offsets and stamped with now(). It is checked as append-only instead: every earlier session
  must still be there with the same input hash.

The last successful snapshot lives in the pipeline output volume (/work/M2/output/checks), so `docker compose
down -v` resets it together with the warehouse. Each run's report is also copied to M3/airflow/evidence/checks.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

from marketsim_m2.contracts import ContractHalt

SCHEMAS = ("dw", "analytics", "stream")
JOURNAL = "stream.completed_session"
M2_TEST = "test_idempotent_load"
RESULT_TAG = "M3_CHECKS_M2_RESULT "
STATE = "latest_success.json"


class ChecksFailed(ContractHalt):
    """A complete run left the warehouse different from the previous one, or M2's test did not pass."""


# --- snapshots -------------------------------------------------------------------------------------

def tables(connection) -> list:
    """Every ordinary or partitioned table of the compared schemas, as schema.table, in a fixed order."""
    import sqlalchemy as sa

    return list(connection.execute(sa.text(
        "SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = ANY(:schemas) AND c.relkind IN ('r', 'p') ORDER BY n.nspname, c.relname"),
        {"schemas": list(SCHEMAS)}).scalars())


def checksum(connection, qualified: str) -> list:
    """[rows, checksum]: M2's load.checksum expression, for any schema. The checksum is a string, like
    warehouse_retry.json, because the sum of 64-bit hashes outgrows a float."""
    schema, table = qualified.split(".", 1)
    quote = connection.dialect.identifier_preparer.quote
    rows, total = connection.exec_driver_sql(
        f"SELECT count(*), coalesce(sum(hashtextextended(t::text, 0)), 0) FROM {quote(schema)}.{quote(table)} t"
    ).one()
    return [int(rows), str(total)]


def snapshot(engine) -> dict:
    """All compared tables, read in one REPEATABLE READ transaction so they describe a single moment."""
    import sqlalchemy as sa

    with engine.connect().execution_options(isolation_level="REPEATABLE READ") as connection:
        names = tables(connection)
        found = {"tables": {name: checksum(connection, name) for name in names if name != JOURNAL},
                 "journal": {}}
        if JOURNAL in names:
            found["journal"] = dict(connection.execute(sa.text(
                "SELECT session_id, input_hash FROM stream.completed_session ORDER BY session_id")).all())
        connection.rollback()
    return found


def compare(before: dict, after: dict) -> dict:
    """Every difference between two snapshots; identical means a complete rerun changed nothing."""
    old, new = before["tables"], after["tables"]
    changed = [{"table": name, "before": old[name], "after": new[name]}
               for name in sorted(old.keys() & new.keys()) if old[name] != new[name]]
    lost = sorted(s for s, h in before["journal"].items() if after["journal"].get(s) != h)
    result = {"tables_compared": len(old.keys() & new.keys()), "changed": changed,
              "missing": sorted(old.keys() - new.keys()), "added": sorted(new.keys() - old.keys()),
              "journal": {"sessions_before": len(before["journal"]), "sessions_after": len(after["journal"]),
                          "earlier_sessions_lost_or_changed": lost}}
    result["identical"] = not (changed or result["missing"] or result["added"] or lost)
    return result


def describe(comparison: dict) -> str:
    parts = [f"{c['table']} {c['before']} -> {c['after']}" for c in comparison["changed"]]
    parts += [f"{t} disappeared" for t in comparison["missing"]] + [f"{t} appeared" for t in comparison["added"]]
    if comparison["journal"]["earlier_sessions_lost_or_changed"]:
        parts.append(f"{len(comparison['journal']['earlier_sessions_lost_or_changed'])} earlier stream sessions "
                     "were removed or changed")
    return "; ".join(parts)


# --- M2's run-twice test, unchanged ----------------------------------------------------------------

def _child(module: str, tests_dir: str) -> int:
    """Runs inside the child process: the whole M2 test file, reported as one JSON line."""
    sys.path.insert(0, tests_dir)
    suite = unittest.defaultTestLoader.loadTestsFromName(module)
    result = unittest.TextTestRunner(stream=sys.stdout, verbosity=2).run(suite)
    print(RESULT_TAG + json.dumps({
        "tests_run": result.testsRun, "skipped": len(result.skipped), "failures": len(result.failures),
        "errors": len(result.errors), "unexpected_successes": len(result.unexpectedSuccesses),
        "skip_reasons": sorted({reason for _, reason in result.skipped})}), flush=True)
    return 0


def run_m2_test(tests_dir: Path, module: str = M2_TEST) -> dict:
    """Run M2's test file in a child process (its pandas frames leave with it) and stream its log."""
    command = [sys.executable, "-u", str(Path(__file__).resolve()), "--m2-test", module, str(tests_dir)]
    log, outcome = [], None
    with subprocess.Popen(command, cwd=tests_dir, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, encoding="utf-8", errors="replace") as child:
        for line in child.stdout:
            print(line, end="", flush=True)
            if line.startswith(RESULT_TAG):
                outcome = json.loads(line[len(RESULT_TAG):])
            else:
                log.append(line)
    return judge(outcome, child.returncode, "".join(log), module)


def judge(outcome, returncode: int, log: str, module: str = M2_TEST) -> dict:
    """Passed only if tests ran, none failed, and none were skipped: a skip would prove nothing."""
    report = {"test": f"M2/tests/{module}.py", "returncode": returncode, "log": log,
              **(outcome or {"tests_run": 0, "skipped": 0, "failures": 0, "errors": 1,
                             "unexpected_successes": 0, "skip_reasons": ["the test process gave no result"]})}
    report["passed"] = (returncode == 0 and outcome is not None and report["tests_run"] > 0
                        and report["skipped"] == 0 and report["failures"] == 0 and report["errors"] == 0
                        and report["unexpected_successes"] == 0)
    return report


# --- files ---------------------------------------------------------------------------------------

def _write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as staging:
        pending = Path(staging) / path.name
        pending.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")
        os.replace(pending, path)


def run_key(run_id: str) -> str:
    """A readable, safe file name for a DAG run ID; the hash keeps distinct IDs apart."""
    readable = re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id)[:80].strip("._") or "run"
    return f"{readable}_{hashlib.sha256(run_id.encode()).hexdigest()[:8]}"


def baseline(state, run_id: str):
    """The previous successful run to compare with. A retry of the run that already passed compares with
    what that run was compared with, not with itself."""
    if state is None:
        return None
    if state["run_id"] == run_id:
        return state.get("previous")
    return {"run_id": state["run_id"], "snapshot": state["snapshot"]}


def save_evidence(report: dict, log: str, evidence_dir) -> list:
    """Copy this run's report and M2 test log to M3/airflow/evidence/checks, when that folder is mounted."""
    if not evidence_dir:
        return []
    folder, name = Path(evidence_dir), run_key(report["run_id"])
    try:
        _write_json(folder / f"{name}.json", report)
        (folder / f"{name}_m2_run_twice.txt").write_text(log, encoding="utf-8")
    except OSError as error:  # the authoritative copy is in the output volume; never fail the DAG on this
        print(f"checks: could not write evidence to {folder}: {error}", file=sys.stderr, flush=True)
        return []
    return [str(folder / f"{name}.json"), str(folder / f"{name}_m2_run_twice.txt")]


# --- the stage -----------------------------------------------------------------------------------

def checks(output_dir: Path, engine_factory=None, m2_runner=None, take_snapshot=snapshot) -> dict:
    from marketsim_m2 import config

    run_id = os.environ.get("MARKETSIM_RUN_ID", "manual")
    folder = output_dir / "checks"
    state_file = folder / STATE
    state = json.loads(state_file.read_text(encoding="utf-8")) if state_file.is_file() else None
    against = baseline(state, run_id)

    if engine_factory is None:
        from marketsim_m2 import warehouse
        engine_factory = warehouse.engine
    engine = engine_factory()
    try:
        left_by_dag = take_snapshot(engine)
        m2 = (m2_runner or run_m2_test)(config.M2_DIR / "tests")
        after_test = take_snapshot(engine)
    finally:
        engine.dispose()

    test_left_unchanged = compare(left_by_dag, after_test)
    comparison = compare(against["snapshot"], after_test) if against else None
    problems = []
    if not m2["passed"]:
        problems.append(f"M2's run-twice test did not pass ({m2['tests_run']} run, {m2['failures']} failed, "
                        f"{m2['errors']} errors, {m2['skipped']} skipped: {', '.join(m2['skip_reasons'])})")
    if not test_left_unchanged["identical"]:
        problems.append("M2's test loads changed the warehouse: " + describe(test_left_unchanged))
    if comparison and not comparison["identical"]:
        problems.append(f"the warehouse differs from successful run {against['run_id']}: " + describe(comparison))

    report = {
        "stage": "checks", "run_id": run_id, "try_number": int(os.environ.get("MARKETSIM_TRY_NUMBER", "1")),
        "status": "failed" if problems else "passed", "problems": problems,
        "schemas": list(SCHEMAS), "left_out": ["dashboard.refresh_status", JOURNAL + " (checked append-only)"],
        "m2_run_twice": {k: v for k, v in m2.items() if k != "log"},
        "m2_test_left_warehouse_unchanged": test_left_unchanged["identical"],
        "compared_with_run_id": against["run_id"] if against else None,
        "comparison": comparison
        or {"note": "no earlier successful run to compare with; this snapshot becomes the baseline"},
        "snapshot": after_test["tables"], "stream_sessions": len(after_test["journal"]),
    }
    _write_json(folder / "runs" / f"{run_key(run_id)}.json", report)
    report["evidence"] = save_evidence(report, m2["log"], os.environ.get("MARKETSIM_CHECKS_EVIDENCE"))
    if problems:
        raise ChecksFailed("; ".join(problems))
    # Only a passing run becomes the next run's baseline.
    _write_json(state_file, {"run_id": run_id, "snapshot": after_test, "previous": against})
    return {k: v for k, v in report.items() if k != "snapshot"}


if __name__ == "__main__" and sys.argv[1:2] == ["--m2-test"]:
    sys.exit(_child(sys.argv[2], sys.argv[3]))
