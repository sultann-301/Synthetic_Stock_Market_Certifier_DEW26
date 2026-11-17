# Data dictionary: MarketSim Milestone 2

Every decision Milestone 2 makes, stated and justified, and (as the tables are built) every column
of the warehouse and analytics tables. Each decision carries a tag:

- **Given:** written in the M2 brief, the project overview, the Dataset Description (DD) or a lab;
  the place is cited.
- **Ours:** a choice the brief leaves to us; the reason and the option not taken are given.

Decision IDs are `M2-T<task>-<n>`, after the task of the M2 roadmap that made them. The `M2-` prefix
keeps them apart from Milestone 1's IDs (`D-T5-3` and so on), which stay in
[M1's data dictionary](../../M1/docs/data_dictionary.md).

## Policies kept from Milestone 1

M2 builds on M1's cleaning module, so M1's five required policies still hold unchanged: null (1),
time convention (2), symbol resolution (3), deduplication (4) and reconciliation (5). They are
stated once, in [M1's data dictionary](../../M1/docs/data_dictionary.md#policies), and not copied
here, so the two can never disagree. Where M2 adds to one of them (for example, the stream in T13),
the addition is recorded below under its task.

## Decisions by task

### T0: folder layout, environment and setup checks

| ID | Decision | Tag | Why | Option not taken |
|---|---|---|---|---|
| M2-T0-1 | M2 reads the course pack from `M1/data/raw`, read-only, and never copies it. | Ours | One raw zone, already checksummed in M1's T0. | A copy in `M2/`: about 60 MB more in git, and two copies that could drift apart. |
| M2-T0-2 | M2 imports M1's `marketsim` package from `M1/` and never edits anything inside `M1/`. Importing `marketsim_m2` adds `M1/` to the end of Python's search path. | Ours | M1 is submitted and graded as it is. The brief says M2 builds on the M1 cleaning module, and importing it means the batch and the stream follow exactly the same rules. A problem found in M1's code is handled on the M2 side and recorded here. | A copy of the module in `M2/`: a fix to one copy would not reach the other. |
| M2-T0-3 | Versions pinned from the labs that teach each tool: Pandera 0.33.1 (Lab 4), DuckDB 1.5.6 and pyarrow 26.0.0 (Lab 5), confluent-kafka 2.16.1 and pyspark-client 4.2.1 (Lab 7), with M1's pandas 2.3.3, numpy 2.2.6, SQLAlchemy 2.0.54, psycopg 3.3.5 and ipykernel 7.3.0. | Given · Labs 4, 5, 7 | Versions known to work together in the course; every laptop and Docker install exactly the same thing. | Unpinned versions: results could differ between laptops. |
| M2-T0-4 | Pydantic 2.13.5. | Ours | Lab 4 pins 2.13.5 and Lab 7 pins 2.12.5; we take the newer one, from the lab that teaches contracts. | 2.12.5. |
| M2-T0-5 | Python 3.11. | Ours | M1's module and Docker image (`python:3.11-slim`) already run on it, and it is installed on the laptop the work is built on; every pinned package installed on 3.11 without a conflict (`pip check`). The labs use 3.12, which is not installed; 3.14 is too new for numpy 2.2.6. | 3.12 as in the labs, kept as the fallback if a later package refuses 3.11. |
| M2-T0-6 | Code lives in the `marketsim_m2` package from the start, with one notebook per phase that imports it and shows the checks. | Ours | The Kafka consumer and the Spark jobs run as programs, not notebook cells, so the code needs one home; the notebooks then never hold a second copy of a rule. | Notebook first, as in M1, which had to move every function into a module halfway (M1's T10). |
| M2-T0-7 | pyarrow 26.0.0 in M2, where M1 pinned 19.0.1. M1's cleaning code runs under the newer version inside M2. | Ours | Labs 5 and 7 pin 26.0.0, and M2 has its own environment. T4 checks that M1's code gives the same curated tables under 26 by comparing them with `M1/output`. | Keeping 19.0.1: older than the labs' Parquet and DuckDB material. |
