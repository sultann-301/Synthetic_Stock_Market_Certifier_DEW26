"""Run the Spark analyses and save each as a named PostgreSQL table in the analytics schema.

    docker compose exec workbench python -m marketsim_m2.spark.run            every analysis built so far
    docker compose exec workbench python -m marketsim_m2.spark.run A3 A5      only these

T18 adds the five DataFrame-API analyses (A1 to A5, analyses_df.py); T19 the five Spark SQL ones (S1 to S5,
analyses_sql.py). Each table is written by Spark over JDBC with mode "overwrite", so a rerun replaces it
(decision M2-T18-3). Then PostgreSQL is given the table's primary key, which states its grain and refuses a
duplicate row, and a comment naming the grain (M2-T18-4). S5, the certification scorecard, is also copied into
dw.run_certification in one transaction (M2-T19-8). Needs our regime labels in the warehouse (T17).
"""
import argparse
import sys
import time

import sqlalchemy as sa

from marketsim_m2 import config, warehouse
from marketsim_m2.spark import analyses_df, analyses_sql, session

WRITE_OPTIONS = {**config.SPARK_JDBC_PROPERTIES, "batchsize": "10000"}


def catalogue() -> dict:
    """name -> (code, key, grain) of every analysis built so far: T18's A1 to A5, then T19's S1 to S5."""
    return {**analyses_df.TABLES, **analyses_sql.TABLES}


def task(code: str) -> str:
    return "T18" if code.startswith("A") else "T19"


CERTIFICATION = (  # two statements, run in one transaction
    "DELETE FROM dw.run_certification",
    "INSERT INTO dw.run_certification (run_id, stylized_fact, measure, value, threshold, passed, note) "
    "SELECT run_id, stylized_fact, measure, value, threshold, passed, "
    "       note || ' (n = ' || observations || '; ' || null_model || ')' "
    "FROM analytics.certification_scorecard",
)


def save(frame, name: str, key: tuple, grain: str, code: str, engine) -> int:
    """Write one analysis to analytics.<name>, then add its key and comment; returns the rows PostgreSQL holds."""
    frame.write.jdbc(config.SPARK_JDBC_URL, f"analytics.{name}", mode="overwrite", properties=WRITE_OPTIONS)
    with engine.begin() as connection:
        connection.exec_driver_sql(f"ALTER TABLE analytics.{name} ADD PRIMARY KEY ({', '.join(key)})")
        comment = f"{code} ({task(code)}): Grain: {grain}.".replace("'", "''")
        connection.exec_driver_sql(f"COMMENT ON TABLE analytics.{name} IS '{comment}'")
        return connection.exec_driver_sql(f"SELECT count(*) FROM analytics.{name}").scalar()


def main(argv=None) -> int:
    tables = catalogue()
    codes = {code: name for name, (code, _, _) in tables.items()}
    parser = argparse.ArgumentParser(description="Run the Spark analyses into PostgreSQL (schema analytics).")
    parser.add_argument("only", nargs="*", metavar="CODE", help=f"run only these analyses: {', '.join(sorted(codes))} (default: all)")
    args = parser.parse_args(argv)
    unknown = sorted(set(args.only) - set(codes))
    if unknown:
        parser.error(f"unknown analysis {', '.join(unknown)}; choose from {', '.join(sorted(codes))}")
    chosen = [codes[code] for code in args.only] if args.only else list(tables)

    engine = sa.create_engine(config.POSTGRES_URL)
    warehouse.create_schema(engine)  # the analytics schema exists
    spark = session.get_spark()
    try:
        started = time.perf_counter()
        data = analyses_df.inputs(spark)
        frames = analyses_df.build(spark, data)
        frames.update(analyses_sql.build(spark, data, frames))
        for name in chosen:
            code, key, grain = tables[name]
            began = time.perf_counter()
            rows = save(frames[name], name, key, grain, code, engine)
            print(f"{code} analytics.{name:<25} {rows:>9,} rows  key ({', '.join(key)})  {time.perf_counter() - began:5.1f} s",
                  flush=True)
            if name == "certification_scorecard":
                with engine.begin() as connection:
                    for statement in CERTIFICATION:
                        connection.exec_driver_sql(statement)
                    copied = connection.exec_driver_sql("SELECT count(*) FROM dw.run_certification").scalar()
                print(f"   dw.run_certification {copied} rows, copied from the scorecard", flush=True)
        print(f"{len(chosen)} analyses written in {time.perf_counter() - started:.0f} s")
    finally:
        spark.stop()
        engine.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(main())
