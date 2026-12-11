"""Run against the populated M3 warehouse: the checks snapshot agrees with M2's own checksums."""
import os
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import checks
from marketsim_m2 import config, warehouse
from marketsim_m2.warehouse import load


@unittest.skipUnless(config.M2_DIR == Path("/work/M2") and os.environ.get("AIRFLOW__CORE__EXECUTOR"),
                     "run inside the M3 Airflow container against its populated warehouse")
class TestSnapshot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = warehouse.engine()
        cls.snapshot = checks.snapshot(cls.engine)

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def test_dw_tables_match_m2_snapshot_exactly(self):
        """The same rows and checksums M2's run-twice test and warehouse_retry.json compare."""
        ours = {name.split(".", 1)[1]: value for name, value in self.snapshot["tables"].items()
                if name.startswith("dw.")}
        theirs = {table: [int(rows), str(total)] for table, (rows, total) in load.snapshot(self.engine).items()}
        self.assertEqual(ours, theirs)

    def test_covers_the_three_schemas_and_leaves_out_moving_tables(self):
        schemas = {name.split(".", 1)[0] for name in self.snapshot["tables"]}
        self.assertEqual(schemas, set(checks.SCHEMAS))
        self.assertNotIn(checks.JOURNAL, self.snapshot["tables"])
        self.assertFalse(any(name.startswith("dashboard.") for name in self.snapshot["tables"]))
        self.assertGreater(len(self.snapshot["journal"]), 0)

    def test_an_unchanged_warehouse_compares_identical(self):
        self.assertTrue(checks.compare(self.snapshot, checks.snapshot(self.engine))["identical"])


if __name__ == "__main__":
    unittest.main()
