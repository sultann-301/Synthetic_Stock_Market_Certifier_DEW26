"""T1: PostgreSQL, Kafka and Spark answer from wherever the tests run.

Run them in the workbench: docker compose exec workbench python -m unittest discover -s tests
Each test is skipped, with the reason, when its service is not running or when a library it needs
cannot load here (on a Windows laptop with Smart App Control on, psycopg and confluent-kafka are
blocked: decision M2-T1-8). The T0 tests still run anywhere.
"""
import importlib
import unittest

from marketsim_m2 import setup_checks


def needs(service: str, *modules: str):
    """Skip the test class unless the service answers and every module can be imported here."""
    host, port = setup_checks.service_addresses()[service]
    if not setup_checks.port_open(port, host):
        return unittest.skip(f"{service} does not answer at {host}:{port}: start it with docker compose up -d")
    for module in modules:
        try:
            importlib.import_module(module)
        except ImportError as error:
            return unittest.skip(f"{module} cannot load here ({error}); run the tests in the workbench")
    return lambda cls: cls


@needs("postgres", "psycopg")
class TestPostgres(unittest.TestCase):
    def test_version_and_database(self):
        result = setup_checks.check_postgres()
        self.assertTrue(result["server_version"].startswith("17.11"), result)
        self.assertEqual(result["database"], "marketsim")


@needs("kafka", "confluent_kafka")
class TestKafka(unittest.TestCase):
    def test_message_out_and_back_and_no_auto_created_topic(self):
        result = setup_checks.check_kafka()
        self.assertEqual(result["test_topic_partitions"], 3)
        self.assertTrue(result["delivered"])
        self.assertEqual(result["message_back"]["value"], "hello from M2")
        self.assertIsNotNone(result["unknown_topic_error"], "producing to an unknown topic must fail")
        self.assertFalse(result["unknown_topic_created"], "automatic topic creation must be off")


@needs("spark connect", "pyspark", "psycopg")
class TestSpark(unittest.TestCase):
    def test_count_jdbc_and_mounted_folder(self):
        result = setup_checks.check_spark()
        self.assertEqual(result["spark_version"], "4.2.1")
        self.assertEqual(result["range_count"], 10)
        self.assertEqual(result["jdbc_rows_back"], [(1, "open"), (2, "midday"), (3, "close")])
        self.assertEqual(result["mounted_file_rows"], 5)


if __name__ == "__main__":
    unittest.main()
