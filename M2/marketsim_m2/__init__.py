"""MarketSim M2: contracts, warehouse, storage, Kafka and Spark.

Imports M1's cleaning package without modifying it. The batch pipeline and stream
share its rules. Entry points and saved evidence: ../README.md.
Results: ../docs/report.md. Fields, model and policies: ../docs/data_dictionary.md.
Metrics: ../docs/metrics.md. Known issues: ../docs/data_quality_findings.md.
"""
from marketsim_m2 import config

config.add_m1_to_path()
