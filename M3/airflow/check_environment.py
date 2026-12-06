"""Check pipeline imports, exact package pins and shared Spark storage without loading facts.

Run from M3: docker compose exec airflow-scheduler /opt/marketsim/bin/python \
    /work/M3/airflow/check_environment.py
"""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from marketsim import cleaning
from marketsim_m2 import config, pipeline, setup_checks
from marketsim_m2.spark.session import get_spark


def main():
    assert sys.version_info[:2] == (3, 11), sys.version
    assert sys.prefix == "/opt/marketsim", sys.prefix
    assert importlib.util.find_spec("airflow") is None, "Airflow leaked into the pipeline environment"
    versions = setup_checks.check_versions()
    assert versions["ok"].all(), versions.to_string(index=False)
    assert Path(pipeline.__file__).is_relative_to("/work/M2")
    assert Path(cleaning.__file__).is_relative_to("/work/M1")
    assert all((config.RAW_DIR / name).is_file() for name in config.RAW_FILES)
    mounts = {parts[1]: parts[3].split(",")
              for line in Path("/proc/mounts").read_text().splitlines()
              if (parts := line.split())}
    for source in ["/work/M1", "/work/M2", "/work/M3/airflow"]:
        assert "ro" in mounts[source], f"Source mount is writable: {source}"

    # A unique temporary folder avoids touching real pipeline outputs on repeat checks.
    with tempfile.TemporaryDirectory(prefix="_environment_check_", dir=config.DATA_DIR) as folder:
        # Spark reads as a different Linux user in its own container.
        Path(folder).chmod(0o755)
        parquet_path = Path(folder) / "probe.parquet"
        pq.write_table(pa.table({"n": [1, 2, 3]}), parquet_path)
        spark = get_spark()
        try:
            spark_path = f"{config.SPARK_DATA_DIR}/{Path(folder).name}/probe.parquet"
            rows = sorted(row.n for row in spark.read.parquet(spark_path).collect())
            assert rows == [1, 2, 3], rows
            spark_version = spark.version
        finally:
            spark.stop()

    with tempfile.TemporaryDirectory(prefix="_environment_check_", dir=config.OUTPUT_DIR) as folder:
        probe = Path(folder) / "probe.txt"
        probe.write_text("shared output is writable", encoding="utf-8")
        assert probe.read_text(encoding="utf-8") == "shared output is writable"

    print(json.dumps({
        "status": "passed",
        "python": sys.version.split()[0],
        "pipeline_environment": sys.prefix,
        "airflow_isolated": True,
        "packages": versions.to_dict(orient="records"),
        "raw_files_visible": len(config.RAW_FILES),
        "source_mounts_read_only": True,
        "data_path": str(config.DATA_DIR),
        "output_path": str(config.OUTPUT_DIR),
        "spark_version": spark_version,
        "spark_read_values": rows,
        "output_writable": True,
    }, indent=2))


if __name__ == "__main__":
    main()
