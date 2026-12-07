"""Run against the populated M3 warehouse; keep live refreshes out of the fixture-only suite."""
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run_stage as stages
from marketsim_m2 import config, warehouse
from marketsim_m2.warehouse import aggregates, load


@unittest.skipUnless(config.M2_DIR == Path("/work/M2") and os.environ.get("AIRFLOW__CORE__EXECUTOR"),
                     "run inside the M3 Airflow container against its populated warehouse")
class TestDashboardPrep(unittest.TestCase):
    def test_repeatable_refresh_and_failed_refresh_preserves_last_success(self):
        engine = warehouse.engine()
        self.addCleanup(engine.dispose)
        before = load.checksums(engine, aggregates.AGGREGATES)
        with patch.dict(os.environ, {"MARKETSIM_RUN_ID": "dashboard-prep-test'1"}):
            first = stages.dashboard_prep(config.RAW_DIR, config.OUTPUT_DIR)
        with patch.dict(os.environ, {"MARKETSIM_RUN_ID": "dashboard-prep-test-2"}):
            second = stages.dashboard_prep(config.RAW_DIR, config.OUTPUT_DIR)
        self.assertEqual(before, load.checksums(engine, aggregates.AGGREGATES))
        self.assertGreater(second["data_as_of"], first["data_as_of"])

        rebuild = aggregates.build

        def fail_after_rebuild(connection):
            rebuild(connection)
            connection.exec_driver_sql("DELETE FROM dw.data_quality_metrics")
            raise RuntimeError("Interrupted dashboard refresh")

        with patch.object(aggregates, "build", side_effect=fail_after_rebuild):
            with self.assertRaisesRegex(RuntimeError, "Interrupted dashboard refresh"):
                stages.dashboard_prep(config.RAW_DIR, config.OUTPUT_DIR)
        self.assertEqual(before, load.checksums(engine, aggregates.AGGREGATES))
        with engine.connect() as connection:
            rows = connection.exec_driver_sql(
                "SELECT dag_run_id, data_as_of FROM dashboard.refresh_status").mappings().all()
        self.assertEqual(len(rows), 1)
        self.assertEqual(dict(rows[0]), {k: second[k] for k in ("dag_run_id", "data_as_of")})


if __name__ == "__main__":
    unittest.main()
