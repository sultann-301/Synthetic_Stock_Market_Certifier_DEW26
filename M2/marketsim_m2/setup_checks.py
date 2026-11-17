"""Setup checks: the environment (T0) and the four services of docker-compose.yml (T1).

Notebook 00 shows these checks and tests/test_setup.py and tests/test_services.py assert them, so
both run the same code. Every service check cleans up after itself: the test topic, the test table
and the test file are deleted again.
"""
import contextlib
import re
import shutil
import socket
import sys
import time
import uuid
from importlib import metadata
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd

from marketsim_m2 import config

PYTHON = (3, 11)  # decision M2-T0-5
PIN = re.compile(r"(?P<name>[A-Za-z0-9_.-]+)(\[[^\]]*\])?==(?P<version>\S+)")


# --- T0: the environment and the raw zone -----------------------------------------------------

def pinned_versions(requirements=config.M2_DIR / "requirements.txt") -> dict:
    """Package name -> pinned version, from requirements.txt. Every package line must use ==."""
    pins = {}
    for line in requirements.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        match = PIN.fullmatch(line)
        assert match, f"requirements.txt line is not pinned with ==: {line!r}"
        pins[match["name"]] = match["version"]
    return pins


def check_versions() -> pd.DataFrame:
    """One row per pinned package: the version asked for, the one installed, and whether they match."""
    rows = []
    for name, pinned in pinned_versions().items():
        try:
            installed = metadata.version(name)
        except metadata.PackageNotFoundError:
            installed = None
        rows.append({"package": name, "pinned": pinned, "installed": installed, "ok": installed == pinned})
    return pd.DataFrame(rows)


def python_ok() -> bool:
    """True when this is the Python version M2 is pinned to."""
    return sys.version_info[:2] == PYTHON


def check_raw_files() -> pd.DataFrame:
    """M1's own checksum check, run on the raw zone M2 reads: one row per file in SHA256SUMS."""
    from marketsim.cleaning import check_raw_files as m1_check_raw_files

    return m1_check_raw_files(config.RAW_DIR)


# --- T1: the four services answer -------------------------------------------------------------

def running_in_docker() -> bool:
    """True inside a container (the workbench), False on the laptop."""
    return Path("/.dockerenv").exists()


def service_addresses() -> dict:
    """Host and port of each data service, as the code running here reaches it.

    In the workbench these are the service names (postgres:5432, kafka:19092, spark:15002); on the
    laptop, 127.0.0.1 and the published ports. Both come from config.py.
    """
    postgres = urlsplit(config.POSTGRES_URL)
    kafka_host, kafka_port = config.KAFKA_BOOTSTRAP.split(",")[0].rsplit(":", 1)
    spark = urlsplit(config.SPARK_REMOTE)
    return {
        "postgres": (postgres.hostname, postgres.port),
        "kafka": (kafka_host, int(kafka_port)),
        "spark connect": (spark.hostname, spark.port),
    }


def port_open(port: int, host: str = "127.0.0.1", timeout: float = 1.0) -> bool:
    """True when something accepts a TCP connection on host:port (the service is up)."""
    with contextlib.suppress(OSError):
        with socket.create_connection((host, port), timeout=timeout):
            return True
    return False


def check_ports() -> pd.DataFrame:
    """One row per data service: the address used from here, and whether it answers."""
    return pd.DataFrame(
        [{"service": name, "address": f"{host}:{port}", "answers": port_open(port, host)} for name, (host, port) in service_addresses().items()]
    )


def check_postgres() -> dict:
    """The laptop connects to PostgreSQL through 127.0.0.1 and asks for its version."""
    import sqlalchemy as sa

    engine = sa.create_engine(config.POSTGRES_URL)
    try:
        with engine.connect() as connection:
            version = connection.execute(sa.text("SHOW server_version")).scalar()
            database = connection.execute(sa.text("SELECT current_database()")).scalar()
    finally:
        engine.dispose()
    return {"server_version": version, "database": database}


def check_kafka(timeout: float = 30.0) -> dict:
    """A message goes out and comes back through a 3-partition test topic, and an unknown topic stays unknown.

    The test topic and its consumer group are deleted afterwards. The second half proves that
    automatic topic creation is off: producing to a topic nobody created fails and creates nothing.
    """
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    bootstrap = {"bootstrap.servers": config.KAFKA_BOOTSTRAP}
    admin = AdminClient(bootstrap)
    topic = f"marketsim.smoke-test-{uuid.uuid4().hex[:8]}"
    group = f"{topic}-reader"
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(timeout)
    try:
        partitions = len(admin.list_topics(topic=topic, timeout=timeout).topics[topic].partitions)

        delivered = []
        producer = Producer(bootstrap)
        producer.produce(topic, key="T1", value="hello from M2", on_delivery=lambda err, msg: delivered.append(err))
        producer.flush(timeout)

        consumer = Consumer({**bootstrap, "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
        consumer.subscribe([topic])
        received, deadline = None, time.monotonic() + timeout
        while received is None and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                received = {"key": message.key().decode(), "value": message.value().decode(), "partition": message.partition()}
        consumer.close()
    finally:
        admin.delete_topics([topic])[topic].result(timeout)
    with contextlib.suppress(Exception):
        admin.delete_consumer_groups([group])[group].result(timeout)

    unknown = f"marketsim.never-created-{uuid.uuid4().hex[:8]}"
    errors = []
    probe = Producer({**bootstrap, "message.timeout.ms": 5000})
    probe.produce(unknown, value="x", on_delivery=lambda err, msg: errors.append(err))
    probe.flush(15)
    return {
        "test_topic_partitions": partitions,
        "delivered": delivered == [None],
        "message_back": received,
        "unknown_topic_error": errors[0].name() if errors and errors[0] is not None else None,
        "unknown_topic_created": unknown in admin.list_topics(timeout=timeout).topics,
    }


def check_spark() -> dict:
    """Spark counts on the server, writes a table into PostgreSQL over JDBC, and reads a mounted file.

    The laptop reads the JDBC table back through its own address, then drops it; the test file the
    laptop writes into M2/data is read by Spark at /opt/m2/data, then deleted.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    import sqlalchemy as sa
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote(config.SPARK_REMOTE).getOrCreate()
    try:
        version = spark.version
        counted = spark.range(10).count()

        table = "public.spark_smoke_test"
        rows = spark.createDataFrame([(1, "open"), (2, "midday"), (3, "close")], "id INT, band STRING")
        rows.write.jdbc(config.SPARK_JDBC_URL, table, mode="overwrite", properties=config.SPARK_JDBC_PROPERTIES)
        engine = sa.create_engine(config.POSTGRES_URL)
        try:
            with engine.begin() as connection:
                back = [tuple(row) for row in connection.execute(sa.text(f"SELECT id, band FROM {table} ORDER BY id"))]
                connection.execute(sa.text(f"DROP TABLE {table}"))
        finally:
            engine.dispose()

        folder = config.DATA_DIR / "_smoke_test"
        folder.mkdir(parents=True, exist_ok=True)
        try:
            pq.write_table(pa.table({"n": [1, 2, 3, 4, 5]}), folder / "part-0.parquet")
            seen = spark.read.parquet(f"{config.SPARK_DATA_DIR}/_smoke_test").count()
        finally:
            shutil.rmtree(folder)
    finally:
        spark.stop()
    return {"spark_version": version, "range_count": counted, "jdbc_rows_back": back, "mounted_file_rows": seen}
