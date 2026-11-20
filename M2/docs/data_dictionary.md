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

### T1: the Docker stack

| ID | Decision | Tag | Why | Option not taken |
|---|---|---|---|---|
| M2-T1-1 | Kafka `apache/kafka:4.4.0` as one container that is both broker and controller (KRaft mode), with an inside listener `kafka:19092` for containers and an outside listener `127.0.0.1:9094` for the laptop; Spark 4.2.1 as a Spark Connect server built from `apache/spark:4.2.1-python3` with Lab 7's four Kafka connector jars, reached through `pyspark-client`. | Given · Lab 7 | The lab's tested setup. A client is told to come back through the address its listener advertises, so each side of Docker needs its own. Spark and Java stay in the container; the laptop needs no Java. | ZooKeeper (removed in Kafka 4); a local Spark install with Java on every laptop. |
| M2-T1-2 | PostgreSQL 17.11 and Adminer 5.5.1, with M1's login. | Given · M1, Lab 3 | Already proven together in M1. | None. |
| M2-T1-3 | Project name `marketsim_m2`, with its own network and database volume, and ports 5435 (PostgreSQL), 8082 (Adminer), 9094 (Kafka), 15003 (Spark Connect), 4041 (Spark UI) and 8888 (JupyterLab), each listening on `127.0.0.1` only. Kafka advertises `127.0.0.1`, not `localhost`. | Ours | M1's database is never touched, and the ports differ from M1's (5434, 8081) and the labs' (5433, 8080, 9092, 15002, 4040), so any of those stacks can run beside this one. Nobody else on the network can reach the development passwords. `localhost` tries IPv6 first on Windows and can stall for a minute (M1, T1). | Reusing M1's stack and ports: M2's tables would mix with M1's graded ones. |
| M2-T1-4 | The PostgreSQL JDBC driver 42.7.4 is downloaded into the Spark image when it is built, next to the Kafka jars. | Ours | Spark saves each analysis as a PostgreSQL table (brief, task 5), and Spark speaks to databases through JDBC. A fixed version is fetched once at build time; nothing is downloaded when Spark starts. | `--packages` at start-up: a download on every fresh container, through a cache the container user may not be able to write. |
| M2-T1-5 | Kafka's memory is capped at 512 MB and Spark's at 2 GB; Spark uses 4 shuffle partitions and logs warnings only. | Ours (partitions: Given · Lab 7) | The stream is 1,814 messages, and the whole stack must fit in Docker's memory next to M1's 4.3 GB cleaning peak (T4). At rest it uses about 1.5 GB. Spark's default of 200 shuffle partitions suits clusters, not one laptop; T16 revisits it with the skew measurements. | Kafka's default 1 GB heap; Spark's default 1 GB driver, too small for 4.2 million bars. |
| M2-T1-6 | Kafka's automatic topic creation is off. | Ours | By default Kafka creates any topic the first time it is named, with 1 partition. The raw topic must have 3 (DD App. B), so a typo or an early consumer must get an error, not a wrong topic. T12 creates the three topics on purpose. Checked: producing to an unknown topic fails and creates nothing. | Leaving it on and hoping no one mistypes a name. |
| M2-T1-7 | Spark's session time zone is UTC, and `M2/data` is mounted read-only into the Spark container at `/opt/m2/data`. Spark reaches PostgreSQL as `postgres:5432` whoever starts the job. | Ours (UTC: Given · Lab 7) | UTC matches M1's time convention. Spark reads files from its own disk, so the data folder must be mounted; Spark only reads files and saves its results to PostgreSQL. Spark itself runs inside the stack, so it uses the inside address. | Copying data into the image; a writable mount nobody needs. |
| M2-T1-8 | All of M2's Python runs in a **workbench** container: `python:3.11-slim` with exactly `requirements.txt`, plus JupyterLab 4.5.4 (`requirements-workbench.txt`), with the repository mounted live at `/work` and the inside service addresses set through `MARKETSIM_*` variables. A laptop `M2/.venv` stays possible. | Ours | During T1, Windows' Smart App Control on the build laptop blocked the compiled parts of `psycopg` and `confluent-kafka` (in `M1/.venv` too), while DNS was failing; once the network was back it let them load again. A Linux container does not depend on that check, gives every member the same setup on any operating system, and is the image the one-command run of T24 needs anyway. The team chose this option. | Turning Smart App Control off (it removes a Windows protection and usually cannot be turned back on without resetting Windows); swapping to pure-Python libraries (pg8000, kafka-python), which departs from Lab 7's confluent-kafka and loads 4.2 million rows more slowly. |
| M2-T1-9 | The service tests skip, with their reason, when their service is not running or their library cannot load. | Ours | The T0 tests then still run on any laptop, and a skipped test says exactly what to start or where to run instead. | Failing: a red test for a stopped container says nothing about the code. |

### T2: record contracts and rejection reasons

The supplied roadmap copy lists T2's record models, rejection enum and tests, but omits the
detailed phase/task sections. This implements that stated scope. Reader integration is T3;
whole-table checks and comparison of rebuilt outputs with M1 are T4.

| ID | Decision | Tag | Why | Option not taken |
|---|---|---|---|---|
| M2-T2-1 | `RejectReason` uses exactly M1's eleven names in the same order; `REJECT_PRIORITY` exposes that order. A test compares it directly with M1's source constant. | Given · DD §4 (the names and their order); the test against M1's constant is ours | Rejection reports must retain the same meaning across milestones. | Renaming reasons or inventing another catch-all. |
| M2-T2-2 | Raw Pydantic models check fields, types and nested structure; extra and omitted keys fail. CSV numeric text is explicitly parsed, without accepting booleans or fractional volumes as integers. | Ours | CSV delivers text; JSON and Parquet already carry numeric types. Automatic broad conversion could hide bad values. | Applying the same permissive conversions to every source. |
| M2-T2-3 | All bar fields are required but may contain null. Bar timestamps stay as delivered, and price/range, duplicate, symbol, run and session decisions remain with M1's cleaning. Passing a raw contract does not mean a bar is accepted. | Ours | A duplicate with a missing close must still be `DUPLICATE_BAR`. Present-but-null and omitted keys are distinct structural cases. | Rejecting every bad price or timestamp immediately as `SCHEMA_VIOLATION`. |
| M2-T2-4 | Keep original records for cleaning and quarantine; do not replace them with `model_dump()`. Models do not uppercase tickers, replace sector aliases, fix prices or convert sigma units. | Ours | M1 already owns those policies; type checking must not erase source evidence or change its inputs. | A second cleaning implementation inside the models. |
| M2-T2-5 | Run models check all nested objects and three-state array dimensions. Earnings, split and halt models each require their own details. Stream bars and the `EOS` control marker have separate models. | Ours | An arbitrary dictionary would leave nested fields unchecked; the end marker is not a bar. | Treating any JSON object as valid, or rejecting the end marker as a malformed bar. |
| M2-T2-6 | Define the regime-label model, but test it only with invented records; the real label file remains reserved for T22. | Ours | Completes record coverage without using the answers during preparation or analysis. | Reading real labels in T2's tests. |

#### Boundary for T3 and T13

The enum does not assign reasons. A reader must distinguish unreadable input from a readable
record with structural errors, retain the original payload and source position, and choose only
one reason under the documented priority and available checks. It must not blindly turn all
Pydantic failures into `SCHEMA_VIOLATION` or discard failed records. The existing M1 reason
selection remains responsible for readable batch-bar business rules. Cross-record checks
(duplicates, reference matches and history consistency) cannot be decided by one record model.

Empty CSV delisting dates and closed-day session times remain allowed, as do lowercase tickers,
the `Information Technology` sector alias and percentage-unit sigma values. Reference-file
business checks remain in M1; T4 adds table-level contracts.

### T3: the door, every record checked as it is read

| ID | Decision | Tag | Why | Option not taken |
|---|---|---|---|---|
| M2-T3-1 | Every record of the seven batch files is checked by its T2 model as it is read (`marketsim_m2/readers.py`). A record that fails is quarantined with one enum reason, its source file and row, and its raw payload; nothing is dropped. | Given · M2 brief, task 1 | "A Pydantic model per record type validating where data enters, at the file reader", and "violations go to quarantine with an enum reason, never silently dropped". | None. |
| M2-T3-2 | The door reads each file in its own format, without changing anything: CSV with the `csv` module (every value stays text), JSON with `json` (nested objects stay nested), Parquet in batches with `pyarrow`. M1's own readers then read the file again for cleaning. | Ours | The models must see each record exactly as delivered. The run model checks the nested tree, which M1's reader flattens; pandas would already have converted CSV values. Reading twice costs about a second, except the bars (below). | Validating the DataFrames M1's readers return: by then the shape the contract describes is gone. |
| M2-T3-3 | One reason per refused record, from a written rule (`contracts.reasons.door_reason`): text that is not JSON is `UNPARSEABLE_RECORD`; a required value that is empty (`""` in CSV, `null` in JSON or Parquet) is `MISSING_REQUIRED_FIELD`; every other broken shape is `SCHEMA_VIOLATION`: an omitted or unknown key, a wrong type, a value outside its allowed set, a CSV row with more or fewer fields than its header. Several problems in one record: the first in §4 order. So the stream's close `"N/A"` is `SCHEMA_VIOLATION`. | Ours | Follows M1's null policy (policy 1): a value is missing only when it is empty, and text such as `NA` is never read as missing. T2's models already tell an omitted key from an empty value (M2-T2-3). | Reading `"N/A"` as missing (`MISSING_REQUIRED_FIELD`): the stream would follow a different null policy from the batch. Calling every failure `SCHEMA_VIOLATION`: an empty value would lose its more precise reason. |
| M2-T3-4 | Quarantine or halt, by file. A failure in a reference file (calendar, symbols, symbol history, runs) stops the pipeline with exit code 1, after listing up to five failing rows. A failure in a record file (events, vendor, bars) quarantines that record and the run carries on. A file broken as a whole (a wrong CSV header; `events.json` without its `exchange` and `events`) stops the pipeline, whatever its kind. | Ours (the pattern of Lab 4, "Quarantine or halt") | Every bar depends on the reference files: one wrong calendar row would mislabel thousands of bars, and M1 already stops its cleaning on a bad reference value. One bad bar, vendor row or event is only itself. A wrong header means every row is wrong. | Quarantining reference rows and carrying on with a calendar or symbol list that has holes. |
| M2-T3-5 | Door quarantine rows have exactly the columns of M1's rejects table: `source_file`, `source_row`, `reject_reason`, `reject_detail`, `run_id`, `ticker`, `raw_payload`. `source_row` is the record's 0-based position in its file (a CSV data row, a JSON list position, a Parquet row), with blank CSV lines skipped and not counted as M1's pandas reader does. `raw_payload` is the record as delivered, as text. | Ours | T9 loads both into one `fact_rejected_record`; positions must match M1's so a reject points at the same row either way. | A separate layout for door rejects. |
| M2-T3-6 | Bars are checked in batches of 200,000 rows. | Ours | M1's slice size. Measured on the real file: 4,276,175 bars in about 28 s, with the notebook's kernel peaking near 0.56 GB. | Reading the whole Parquet file into Python objects at once: several GB. |
| M2-T3-7 | The handover: M1's readers read each file and skip only the positions the door quarantined (`readers.admitted`); with nothing quarantined, M1 gets the same frame, untouched. | Ours | The door must not change what M1's cleaning sees beyond removing what it refused, so M1's counts stay comparable (T4 checks them). | Passing the door's own records on to M1: they are dictionaries, not M1's typed frames. |
| M2-T3-8 | `python -m marketsim_m2.pipeline --stage door` writes `output/door_report.csv` (no timings, so a rerun leaves git unchanged) only when it reads the real raw zone; the quarantine goes to `data/door/<raw folder>/quarantine.parquet`, which is not committed. | Ours | A run on a test folder (`--raw-dir`, T4) must never overwrite the committed results. | Writing every run's report into `output/`. |
