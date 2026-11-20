"""T7: the star schema, as PostgreSQL itself describes it. Run in the workbench, with the stack up.

The tests create the schema (an empty dw schema is the intended state) and never leave rows behind:
every write happens inside a transaction that is rolled back.
"""
import unittest

import sqlalchemy as sa

from marketsim_m2.contracts.reasons import REJECT_PRIORITY

try:  # run by `unittest discover -s tests`, which puts tests/ on the path
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_warehouse_schema`
    from tests.test_services import needs

BRIEF_TABLES = {  # the brief's target data model, plus the history table it names
    "dim_run", "dim_symbol", "dim_date", "dim_time", "fact_bar_1m", "fact_bar_daily", "fact_vendor_daily",
    "fact_event", "fact_rejected_record", "run_daily_market", "symbol_daily_stats", "run_certification",
    "data_quality_metrics", "symbol_history",
}


@needs("postgres", "psycopg")
class TestStarSchema(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from marketsim_m2 import warehouse

        cls.warehouse = warehouse
        cls.engine = warehouse.engine()
        warehouse.create_schema(cls.engine)
        cls.model = warehouse.describe(cls.engine)

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def test_running_the_ddl_twice_changes_nothing(self):
        self.warehouse.create_schema(self.engine)
        again = self.warehouse.describe(self.engine)
        for part in ("tables", "keys", "links"):
            self.assertTrue(again[part].equals(self.model[part]), part)
        self.assertEqual(again["reject_reasons"], self.model["reject_reasons"])

    def test_every_table_of_the_brief_exists_with_its_grain(self):
        tables = self.model["tables"].set_index("table_name")
        self.assertTrue(BRIEF_TABLES <= set(tables.index), BRIEF_TABLES - set(tables.index))
        self.assertTrue({"source_file_catalog", "symbol_version"} <= set(tables.index))
        self.assertTrue(tables["grain"].str.startswith("Grain: ").all(), "every table states its grain")

    def test_natural_keys(self):
        keys = {(row.table_name, row.constraint_type, row.columns) for row in self.model["keys"].itertuples()}
        for expected in [
            ("dim_symbol", "PRIMARY KEY", "security_id"),
            ("dim_run", "PRIMARY KEY", "run_id"),
            ("dim_run", "UNIQUE", "run_id, config_version"),
            ("dim_date", "PRIMARY KEY", "date"),
            ("dim_time", "PRIMARY KEY", "minute_of_session"),
            ("fact_bar_1m", "PRIMARY KEY", "bar_id"),
            ("fact_bar_1m", "UNIQUE", "run_id, security_id, bar_start_utc"),
            ("fact_bar_1m", "UNIQUE", "source_file, source_row"),
            ("fact_bar_daily", "PRIMARY KEY", "run_id, security_id, trading_date"),
            ("fact_rejected_record", "PRIMARY KEY", "source_file, source_row"),
            ("symbol_history", "PRIMARY KEY", "security_id, change_type, effective_date"),
        ]:
            self.assertIn(expected, keys)

    def test_facts_link_to_their_dimensions_and_the_catalogue(self):
        links = {(row.table_name, row.column_name, row.references_table) for row in self.model["links"].itertuples()}
        for fact in ("fact_bar_1m", "fact_vendor_daily", "fact_event", "fact_rejected_record"):
            self.assertIn((fact, "source_file", "source_file_catalog"), links)
        for column, dimension in [("run_id", "dim_run"), ("security_id", "dim_symbol"),
                                  ("trading_date", "dim_date"), ("minute_of_session", "dim_time")]:
            self.assertIn(("fact_bar_1m", column, dimension), links)
        self.assertIn(("symbol_history", "security_id", "dim_symbol"), links)
        self.assertNotIn(("fact_rejected_record", "run_id", "dim_run"), links)  # RUN-TEST must be storable

    def test_the_reject_reason_enum_is_the_closed_list_in_order(self):
        self.assertEqual(self.model["reject_reasons"], [reason.value for reason in REJECT_PRIORITY])

    def rolled_back(self, *statements):
        """Run statements in a transaction that is always rolled back; return the error they raise, if any."""
        with self.engine.connect() as connection:
            transaction = connection.begin()
            try:
                for statement in statements:
                    connection.execute(sa.text(statement))
            except sa.exc.DBAPIError as error:
                return error
            finally:
                transaction.rollback()
        return None

    CATALOG_ROW = ("INSERT INTO dw.source_file_catalog VALUES ('x.csv', 'x.csv', 'csv', 1, repeat('0', 64), "
                   "true, 1, 'data rows', '{}', now())")

    def test_a_reason_outside_the_enum_is_refused(self):
        error = self.rolled_back(self.CATALOG_ROW, "INSERT INTO dw.fact_rejected_record VALUES "
                                                   "('x.csv', 0, 'BAD_BAR', 'd', NULL, NULL, '{}')")
        self.assertIsNotNone(error)
        self.assertIn("invalid input value for enum", str(error))
        self.assertIsNone(self.rolled_back(self.CATALOG_ROW, "INSERT INTO dw.fact_rejected_record VALUES "
                                                             "('x.csv', 0, 'DUPLICATE_BAR', 'd', 'RUN-TEST', NULL, '{}')"))

    def test_a_row_pointing_at_an_unknown_file_or_security_is_refused(self):
        error = self.rolled_back("INSERT INTO dw.fact_rejected_record VALUES "
                                 "('nowhere.csv', 0, 'DUPLICATE_BAR', 'd', NULL, NULL, '{}')")
        self.assertIn("foreign key", str(error))
        error = self.rolled_back(self.CATALOG_ROW, "INSERT INTO dw.symbol_history VALUES "
                                                   "('SEC999', 'ticker', 'A', 'B', '2025-01-02', 'x.csv')")
        self.assertIn("foreign key", str(error))


if __name__ == "__main__":
    unittest.main()
