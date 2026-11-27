"""T24: run the existing deliverables sequentially and stop at the first failure."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from marketsim_m2 import config

STEPS = (
    ("batch and warehouse", "marketsim_m2.pipeline", ()),
    ("broken-input evidence", "marketsim_m2.broken_pack", ("--evidence",)),
    ("storage benchmark", "marketsim_m2.storage", ("--benchmark",)),
    ("stream replay and both consumers", "marketsim_m2.workflow", ("stream",)),
    ("late-start proof", "unittest", ("discover", "-s", "tests", "-p", "test_late_start.py", "-v")),
    ("watermark proof", "unittest", ("discover", "-s", "tests", "-p", "test_windows.py", "-v")),
    ("Spark skew", "marketsim_m2.spark.skew", ()),
    ("regime classification", "marketsim_m2.regime", ()),
    ("ten Spark analyses", "marketsim_m2.spark.run", ()),
    ("Spark plan evidence", "marketsim_m2.spark.plan", ()),
    ("independent validation", "marketsim_m2.validate", ()),
    ("reuse or create the one regime score", "marketsim_m2.workflow", ("score",)),
    ("twelve metrics", "marketsim_m2.metrics", ()),
    ("window-function bonus proof", "marketsim_m2.spark.window_check", ()),
)


def check_saved_score(output=config.OUTPUT_DIR, raw=config.RAW_DIR,
                      rule=config.M2_DIR / "marketsim_m2/regime.py"):
    """Return False only when no score exists; partial or stale evidence must stop the run."""
    files = [output / name for name in ("regime_score.csv", "regime_confusion.csv", "regime_score_record.json")]
    if not any(path.exists() for path in files):
        return False
    if not all(path.is_file() for path in files):
        raise ValueError("Incomplete saved regime score; restore its evidence, do not rescore")
    record = json.loads(files[-1].read_text())
    for field, path in [("labels_sha256", raw / "regime_labels.csv"),
                        ("our_labels_sha256", output / "regime_ours.csv"), ("rule_code_sha256", rule)]:
        if hashlib.sha256(path.read_bytes()).hexdigest() != record[field]:
            raise ValueError(f"Saved regime score no longer matches {path.name}; refusing to rescore")
    return True


def score():
    if check_saved_score():
        print("Reusing the recorded regime score; all three fingerprints match", flush=True)
        return 0
    return subprocess.run([sys.executable, "-m", "marketsim_m2.metrics", "--score-regimes"],
                          cwd=config.M2_DIR).returncode


def stream():
    from marketsim_m2.stream.producer import main as produce
    from marketsim_m2.stream.consumer import run

    produce([])
    for watermark in (False, True):
        sessions = 0
        while True:
            result = run(watermark=watermark, idle_timeout=2)
            print(json.dumps({"watermark": watermark, **result}), flush=True)
            if result.get("status") == "no new replay":
                break
            sessions += 1
        if not sessions:
            raise RuntimeError("The newly produced replay was not consumed; check Kafka/group progress")
    return 0


def run_steps(steps=STEPS, report_path=None, execute=None):
    execute = execute or subprocess.run
    report_path = Path(report_path or config.OUTPUT_DIR / "workflow_status.json")
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report = {"started_at_utc": datetime.now(timezone.utc).isoformat(), "status": "running", "steps": []}
    environment = dict(os.environ, PYTHONUNBUFFERED="1", T14_KAFKA_TEST="1", T15_KAFKA_TEST="1",
                       T14_EVIDENCE="docs/evidence/late_start.json", T15_EVIDENCE="docs/evidence/watermark.json")

    def save():
        report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    save()
    for name, module, arguments in steps:
        command = [sys.executable, "-m", module, *arguments]
        print(f"\n=== {name} ===", flush=True)
        began = time.monotonic()
        report["current_step"] = name
        save()
        try:
            code = execute(command, cwd=config.M2_DIR, env=environment).returncode
        except (OSError, KeyboardInterrupt) as error:
            code = 130 if isinstance(error, KeyboardInterrupt) else 1
            report["error"] = str(error)
        report["steps"].append({"name": name, "command": command[1:], "exit_code": code,
                                "seconds": round(time.monotonic() - began, 1)})
        if code:
            report["status"] = "failed"
            save()
            print(f"STOPPED: {name} (exit {code}); later steps were not run", file=sys.stderr, flush=True)
            return code
        save()
    report.update(status="passed", finished_at_utc=datetime.now(timezone.utc).isoformat())
    report.pop("current_step", None)
    save()
    print(f"\nCOMPLETE: all {len(steps)} workflow stages passed", flush=True)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", nargs="?", choices=("all", "stream", "score"), default="all")
    action = parser.parse_args(argv).action
    return {"all": run_steps, "stream": stream, "score": score}[action]()


if __name__ == "__main__":
    sys.exit(main())
