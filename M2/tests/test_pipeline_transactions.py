"""A late validation failure must roll back a pipeline stage's database writes."""
from contextlib import nullcontext
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

import pandas as pd
import sqlalchemy as sa

from marketsim_m2 import config, pipeline, warehouse
from marketsim_m2.contracts.schemas import ZoneHalt
from marketsim_m2.warehouse import aggregates, load, WarehouseHalt

try:
    from test_services import needs
except ImportError:
    from tests.test_services import needs


@needs("postgres", "psycopg")
class TestStageTransactions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = warehouse.engine()
        cls.marker = f"m2_tx_{uuid.uuid4().hex}.marker"
        with cls.engine.begin() as connection:
            connection.exec_driver_sql(f"CREATE SCHEMA {cls.marker.split('.')[0]}")
            connection.exec_driver_sql(f"CREATE TABLE {cls.marker} (value integer NOT NULL)")
            connection.exec_driver_sql(f"INSERT INTO {cls.marker} VALUES (0)")

    @classmethod
    def tearDownClass(cls):
        with cls.engine.begin() as connection:
            connection.exec_driver_sql(f"DROP SCHEMA {cls.marker.split('.')[0]} CASCADE")
        cls.engine.dispose()

    def setUp(self):
        with self.engine.begin() as connection:
            connection.exec_driver_sql(f"UPDATE {self.marker} SET value = 0")
        self.folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(config, "OUTPUT_DIR", Path(self.folder)))
        self.enterContext(patch.object(warehouse, "engine", return_value=self.engine))
        self.enterContext(patch("builtins.print"))

    def value(self, connectable=None):
        return int(aggregates.read(connectable if connectable is not None else self.engine,
                                   f"SELECT value FROM {self.marker}").iloc[0, 0])

    def write(self, connectable, *args):
        # Accept the former engine API too: a regression would commit here before validation.
        with (connectable.begin() if isinstance(connectable, sa.Engine) else nullcontext(connectable)) as connection:
            connection.exec_driver_sql(f"UPDATE {self.marker} SET value = 1")
        return pd.DataFrame([{"table": "fact_bar_daily", "step": "test", "rows": 1}])

    def fact_check(self, connectable, *args, identical=True):
        self.assertEqual(self.value(connectable), 1)  # checks see the stage's uncommitted writes
        return pd.DataFrame([{"table": "fact_bar_daily", "identical": identical,
                              "broken_links": 0, "rows_without_source": 0, "difference": "test failure"}])

    def comparison(self, connectable, equal=True):
        self.assertEqual(self.value(connectable), 1)
        return pd.DataFrame([{"metric": "test", "run_id": "ALL", "numerator": 1,
                              "denominator": 1, "value": 1., "equal": equal}])

    def test_dimension_read_back_failure_rolls_back(self):
        def check(connection, frames):
            self.assertEqual(self.value(connection), 1)
            return pd.DataFrame([{"identical": False}])

        with patch.object(warehouse, "create_schema"), \
                patch.object(load, "dimension_frames", return_value={}), \
                patch.object(load, "missing_dimension_keys", return_value={}), \
                patch.object(load, "load_dimensions", side_effect=self.write), \
                patch.object(load, "round_trip", side_effect=check):
            with self.assertRaises(WarehouseHalt):
                pipeline.stage_dimensions(config.RAW_DIR, {"catalog": {}, "flattened": {}, "curated": {}})
        self.assertEqual(self.value(), 0)

    def test_fact_comparison_and_zone_failures_roll_back(self):
        def check(connection, *args):
            if self.zone_failure:
                self.assertEqual(self.value(connection), 1)
                raise ZoneHalt("injected zone failure")
            return self.fact_check(connection, identical=False)

        with patch.object(load, "fact_frames", return_value={}), \
                patch.object(load, "load_facts", side_effect=self.write), \
                patch.object(load, "checksums", return_value={"fact_bar_daily": (1, 0)}), \
                patch.object(load, "check_facts", side_effect=check):
            for self.zone_failure in [False, True]:
                with self.subTest(zone_failure=self.zone_failure):
                    with self.assertRaises(ZoneHalt if self.zone_failure else WarehouseHalt):
                        pipeline.stage_facts(config.RAW_DIR, {"flattened": {}, "curated": {}})
                    self.assertEqual(self.value(), 0)
        self.assertFalse((Path(self.folder) / "warehouse_checks.csv").exists())

    def test_aggregate_consistency_and_m1_comparison_failures_roll_back(self):
        with patch.object(aggregates, "build", side_effect=self.write):
            for consistency_failure in [False, True]:
                with self.subTest(consistency_failure=consistency_failure), \
                        patch.object(aggregates, "checks", return_value={"days": 1, "bad": int(consistency_failure)}), \
                        patch.object(aggregates, "compare_with_m1",
                                     side_effect=lambda c: self.comparison(c, equal=consistency_failure)):
                    with self.assertRaises(WarehouseHalt):
                        pipeline.stage_aggregates(config.RAW_DIR, {})
                    self.assertEqual(self.value(), 0)
        self.assertFalse((Path(self.folder) / "metrics_vs_m1.csv").exists())

    def test_successful_fact_validation_commits(self):
        with patch.object(load, "fact_frames", return_value={}), \
                patch.object(load, "load_facts", side_effect=self.write), \
                patch.object(load, "checksums", return_value={"fact_bar_daily": (1, 0)}), \
                patch.object(load, "check_facts", side_effect=self.fact_check):
            pipeline.stage_facts(config.RAW_DIR, {"flattened": {}, "curated": {}})
        self.assertEqual(self.value(), 1)
        self.assertTrue((Path(self.folder) / "warehouse_checks.csv").exists())


if __name__ == "__main__":
    unittest.main()
