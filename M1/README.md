# M1: Sources, containers, cleaning

MarketSim Milestone 1: turn seven raw files in three formats into one canonical bar table plus a
rejects table, and document every decision on the way. Due Monday 19 October 2026, 23:59.

## Milestone 1 deliverables

The seven deliverables of the M1 brief, and where each one is:

| Deliverable | Where |
|---|---|
| Profiling notebook | [`notebooks/01_each_table.ipynb`](notebooks/01_each_table.ipynb): sections 1 to 8 read each raw file in its own format, profile it and say what is wrong before anything is cleaned; sections 9 to 16 join the tables and build the outputs. |
| Reusable cleaning module | [`marketsim/cleaning.py`](marketsim/cleaning.py) (every step as a function, with a map of tasks to functions at the top) and [`marketsim/pipeline.py`](marketsim/pipeline.py); 48 unit tests in [`tests/`](tests/). |
| `docker-compose.yml` and run instructions that work from a clean clone | [`docker-compose.yml`](docker-compose.yml), [`Dockerfile`](Dockerfile) and [Run it from a clean clone](#run-it-from-a-clean-clone) below. |
| Curated canonical bar table and rejects table | [`output/canonical_bars/`](output/canonical_bars/) (4,240,455 accepted bars, one Parquet file per run) and [`output/rejects.parquet`](output/rejects.parquet) (35,723 records, one §4 reason each, with source file and row). The daily bars and the vendor reconciliation are in `output/` too. |
| Data dictionary with the null, time-convention, symbol-resolution, dedup and reconciliation policies | [`docs/data_dictionary.md`](docs/data_dictionary.md): the five policies are numbered 1 to 5 at the top, then every decision and every curated column. |
| Data-quality findings | [`docs/data_quality_findings.md`](docs/data_quality_findings.md): 40 findings, each with evidence, how it was detected, the decision and the rows affected, with an index at the top. |
| The four Milestone 1 metrics, each with its policy | [`docs/metrics.md`](docs/metrics.md) and [`output/metrics.csv`](output/metrics.csv): bar completeness 0.998975, OHLC validity 0.999700, reconciliation 0.671775, rejected 0.008353 and late 0.004999, each with its population, window and null policy. |

Against the grading scheme:

| Component | Where it is shown |
|---|---|
| Reading and profiling (5) | Notebook sections 1 to 8: CSV read as text with explicit types, JSON flattened, the Parquet schema checked against §3.5; each section has *Profile* and *What is wrong* before *Clean*. |
| Data dictionary and findings (5) | The two documents above; each policy states its rule, why, what it changes and the options not taken. |
| Cleaning and integration (10) | One time convention (policy 2); dedup on (`run_id`, `ticker`, minute) keeping the earliest arrival (policy 4); symbols resolved as of each bar's date (policy 3); calendar and session check (SES-1 to SES-3); one canonical table; every reject has one §4 reason and its source file and row; reconciliation with matched, mismatched and missing counts (policy 5, `output/reconciliation.csv`). |
| First metrics (8) | `docs/metrics.md`, with the options not taken for each, so any difference from the reference values is explained. |
| Engineering and reproducibility (2) | The `marketsim` module and its tests; `docker compose up --build` from a fresh clone, checked in T19 and T22 (verification log). |

## Layout

| Path | What it holds |
|---|---|
| `data/raw/` | The course pack (`marketsim-pack-v1`, 9 files) exactly as delivered, plus `SHA256SUMS`. Never edited. |
| `notebooks/01_each_table.ipynb` | Each raw file on its own (sections 1 to 8), then the joined steps (9 to 16): read, profile, problems, decisions, cleaning, checks. The profiling deliverable. |
| `data/silver/` | Prepared tables, rebuilt by the notebook or standalone runner. Not committed. |
| `output/` | The curated tables: `canonical_bars/` (one Parquet file per run) and `rejects.parquet` (T15), `daily_derived.parquet` and `reconciliation.csv` (T16), `metrics.csv` (T17). Committed; a rerun writes identical files. |
| `marketsim/` | The reusable module: `cleaning.py` holds every step as a function (a map at the top lists which function does which task), and `pipeline.py` runs them in order. |
| `tests/` | 48 unit tests on small hand-made cases, one file per area: `python -m unittest discover -s tests`. |
| `profile_data.py`, `reports/`, `data_problems.md` | The initial full-data profile: the starting point for the findings. |
| `docs/data_quality_findings.md` | Each problem found, how it was detected, the decision and the rows affected. |
| `docs/data_dictionary.md` | Every policy and decision with its reason, and the columns of the curated tables. |
| `docs/metrics.md` | The four Milestone 1 metrics, each with its population, window and null policy. |
| `Dockerfile`, `docker-compose.yml`, `.env.example` | The pipeline image, and the Compose stack: PostgreSQL, Adminer and the pipeline. |

T10 to T17 continue in notebook 01. Its readers and cleaning functions are shared with
the command-line runner in [marketsim/cleaning.py](marketsim/cleaning.py).
The notebook keeps the inspection, explanations and checks; it imports the same
functions that Docker runs.

The runner writes every curated output of Milestone 1: the bar and rejects tables (T15), the daily
bars and the vendor reconciliation (T16), and the four metrics (T17).

## Run it from a clean clone

You need Git and Docker Desktop, running, with at least 6 GB of memory for Docker (the pipeline
peaks at about 4.3 GB; check with `docker info --format "{{.MemTotal}}"`, in bytes). Nothing else is needed:
no Python, no prepared data. Docker Desktop gives Docker half of the computer's memory by default; to
raise it, use Settings → Resources, or on Windows with WSL 2 set `memory=8GB` under `[wsl2]` in
`%UserProfile%\.wslconfig` and run `wsl --shutdown`.

1. Clone the repository and go into `M1`:

   ```sh
   git clone https://github.com/sultann-301/ya_hanana_ya_sa3dena_m3lomtak_di_3ndena_fintech.git
   cd ya_hanana_ya_sa3dena_m3lomtak_di_3ndena_fintech/M1
   ```

2. Build and run everything:

   ```sh
   docker compose up --build
   ```

   This starts PostgreSQL, waits until it is healthy, then runs the pipeline once (about
   10 minutes on the first run, image build included). The pipeline checks every raw file against
   `SHA256SUMS`, prepares the seven inputs, writes the curated outputs to `output/`, reads every file
   back to verify it, and loads all tables into PostgreSQL's `marketsim` schema in one transaction.
   It ends with the line `Done: 14 tables written and loaded into PostgreSQL (schema marketsim) in … s.`,
   then `pipeline-1 exited with code 0`. PostgreSQL and Adminer keep running; `Ctrl+C` stops them.

3. From a second terminal in `M1`, confirm the pipeline finished cleanly:

   ```sh
   docker compose ps -a
   ```

   The `pipeline` row should say `Exited (0)`. `docker compose logs pipeline` shows its output again.

4. Open Adminer at <http://localhost:8081> and log in with system **PostgreSQL**, server **postgres**,
   username **marketsim**, password **marketsim**, database **marketsim**. Choose schema **marketsim**.
   The five curated tables hold the same rows as the files in `output/`:

   | Table | Rows | File in `output/` |
   |---|---|---|
   | `canonical_bars` | 4,240,455 | `canonical_bars/RUN-2025A.parquet`, `RUN-2025B.parquet`, `RUN-2025C.parquet` |
   | `rejects` | 35,723 | `rejects.parquet` |
   | `daily_derived` | 10,926 | `daily_derived.parquet` |
   | `reconciliation` | 10,926 | `reconciliation.csv` |
   | `metrics` | 10,952 | `metrics.csv` |

   Adminer's table list shows estimated row counts; for the exact count, open **SQL command** and run
   `SELECT count(*) FROM marketsim.canonical_bars;`. The nine prepared tables (`exchange_calendar`,
   `symbols`, `symbol_history`, `symbol_versions`, `sim_runs_timed`, `events_resolved`, `vendor_resolved`,
   `expected_company_days` and `bars_adjusted`) are loaded too; their Parquet copies go to `data/silver/`,
   which is not committed.

5. Stop the stack with `docker compose down`, which keeps the database, or `docker compose down -v`,
   which deletes it.

To run the pipeline again while PostgreSQL is up:

```sh
docker compose run --rm pipeline
```

Each run replaces the generated tables in one transaction, so running twice gives the same database,
never doubled rows, and a failed run leaves the database as it was. Files are replaced one at a time,
each only after it reads back identical; a rerun writes byte-identical files, so git shows no change.
Raw data is mounted read-only. Do not edit the generated tables by hand: the next run replaces them.
Tables named `bars_resolved`, `bars_session_checked` or `bars_checked` exist only in databases left by
runs before T14; they can be ignored, or removed with `docker compose down -v`.

### What the tables hold

`canonical_bars` is the milestone's bar table: the accepted bars in the §5 shape, with primary key
`bar_id`. `rejects` lists every rejected record (35,720 bars and 3 events), each with its source file
and row, one reason from §4 and its raw payload. `daily_derived` holds one daily bar per run, company
and day, and `reconciliation` compares each of those days with the vendor's (`matched`, `mismatched`,
`missing_at_vendor`, `missing_in_ours`). `metrics` holds the four Milestone 1 metrics per run and for
all runs, and completeness per run, company and day; [docs/metrics.md](docs/metrics.md) gives the
policy behind each value. `bars_adjusted` holds every received bar with all its flags, its
`reject_reason` (empty means accepted) and the split adjustment. The columns of every curated table
are in the [data dictionary](docs/data_dictionary.md).

PostgreSQL stores timestamp instants in UTC, except columns ending in `_local`, which hold
New York wall-clock time without a zone; the Parquet files keep named time zones.
Calendar duration columns (`session_open`, `session_close`) are integer nanoseconds
in PostgreSQL, matching pandas' duration storage; `session_minutes` is ordinary minutes.

### Without Docker

After the set-up below, from `M1`:

```sh
python -m marketsim.pipeline
python -m unittest discover -s tests
```

Without `DATABASE_URL`, the command writes and verifies the files only. Compose supplies
the database connection through `DATABASE_URL` and the standard `PG*` environment variables.
Use the `.venv` Python executable or activate that environment first.

## Set up, once

Python 3.11 or 3.12. Run these from this `M1` folder.

Windows (PowerShell):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

macOS or Linux:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

In Antigravity (or VS Code), open the repository, open `M1/notebooks/01_each_table.ipynb`, and choose
the `M1/.venv` interpreter as the notebook kernel. If PowerShell refuses to run `Activate.ps1`, skip it:
the kernel picker uses `.venv` without activating it. If `.venv` is not in the kernel list, run
**Python: Select Interpreter** → **Enter interpreter path…** and pick `M1/.venv/Scripts/python.exe`
(`M1/.venv/bin/python` on macOS). The notebook's setup cells print the library versions and check every
raw file against `SHA256SUMS`.

## Database: PostgreSQL and Adminer

Needs Docker Desktop running. From this `M1` folder:

```sh
docker compose up -d postgres adminer  # start only the database tools
docker compose ps        # postgres should say "healthy"
```

| | Address | Login |
|---|---|---|
| Adminer (in the browser) | <http://localhost:8081> | System **PostgreSQL**, server **postgres**, username **marketsim**, password **marketsim**, database **marketsim** |
| PostgreSQL (from Python on the laptop) | `127.0.0.1:5434` | `postgresql+psycopg://marketsim:marketsim@127.0.0.1:5434/marketsim` |

Both ports listen on `127.0.0.1` only, and they differ from the labs' (5433, 8080), so this stack and a
lab stack can run at the same time. From Python, connect to `127.0.0.1`, not `localhost`: on Windows,
`localhost` tries IPv6 first, and that attempt can stall for a minute before falling back. The values come from defaults in `docker-compose.yml`; to change one,
copy `.env.example` to `.env` and edit it. `docker compose down` stops the stack and keeps the data;
`docker compose down -v` deletes the data too.

## The initial profile

`profile_data.py` scans the six files the first pass covered (all except `events.json`,
`stream_bars.json` and `regime_labels.csv`) in full and writes the reports in `reports/`:

```sh
python profile_data.py
```

It reads `data/raw/` by default (`--data-dir` changes that; `--output-dir` changes where the reports go),
takes about a minute and a half, and needs enough RAM for several copies of the minute bars.
Reports contain examples of flagged records; they do not remove or repair anything.

- [Data problems](data_problems.md): numbered explanations of each issue, affected counts and limits.
- [Inspection report](reports/inspection_report.md): inventory, schemas, missing values, duplicate keys and findings.
- [Detailed profiles](reports/profiles.json): numeric summaries, common values, date ranges, sample records, source SHA-256 fingerprints and check examples.
- [Column profiles](reports/column_profiles.csv): one row per column for the six files.
- [Quality checks](reports/quality_checks.csv): counts and assumptions for every check, including checks with no findings.
- [Minute coverage](reports/bars_daily_coverage.csv): OHLCV aggregates and expected versus observed minute counts per run, day and ticker.

## Verification log

What was run to check each task, and what it showed.

T10 verification on 16 October 2026: the full notebook ran using the shared module; timestamp
regression tests passed; a fresh local checkout plus the proposed changes built and
ran in Docker without a local environment or prepared data. Two runs produced identical
Parquet files and database row/null counts across all eight tables. The bar table stayed
at 4,276,175 rows, with 34,896 late flags and 425 malformed timestamps.

T11 verification: the full notebook and standalone runner pass. The dated symbol table
has 34 versions; resolved bars preserve all 4,276,175 source rows and prior flags.
There are 260 unknown-run bars, 392 unknown-symbol bars, and 425 with unassessable dates.
All vendor rows resolve; three events remain flagged. T11-specific tests cover date
boundaries, history consistency and ambiguous matches. Docker was rerun during the T11 review:
the pipeline loaded all nine tables with matching row counts.

T12 verification: the full notebook and the 11 unit tests pass, and `docker compose up --build`
loaded `bars_session_checked` with all 4,276,175 rows. 16,821 bars are flagged outside the
session (11,346 on the 20 January holiday, 5,415 after the 17 April early close, 60 before the open).

T13 verification: the full notebook and the 15 unit tests pass, and `docker compose up --build`
loaded `bars_checked` (4,276,175 bars, 4,240,455 accepted) and `rejects` (35,723 rows). The
database counts per reason match the notebook: 16,764 outside the session, 14,913 duplicates,
1,272 invalid OHLC, 850 missing fields, 846 out of range, 425 malformed times, 390 unknown
symbols (plus 3 events) and 260 unknown runs.

T14 verification: the full notebook and the 18 unit tests pass, and `docker compose up --build`
loaded `bars_adjusted` (4,276,175 bars). 71,975 JORV bars before the 1 April 2025 split have
`adj_factor` 0.5, 4,203,383 bars have 1.0, and 817 bars with an unknown company or date (all
rejected) have none. JORV's RUN-2025A daily log return from 31 March to 1 April is −0.698 using
`close` and −0.0045 using `adj_close`.

T15 verification: the full notebook and the 20 unit tests pass, and `docker compose up --build`
(about 4 minutes) wrote `output/canonical_bars/` (4,240,455 rows: 1,413,522, 1,413,467 and
1,413,466 per run, 27 to 31 MB per file) and `output/rejects.parquet` (35,723 rows), byte-identical
to the files the notebook wrote. PostgreSQL accepted the primary keys on `canonical_bars.bar_id`
and on `rejects` (`source_file`, `source_row`). 35,970 canonical bars carry a quality flag.

T16 and T17 verification on 17 October 2026: the full notebook (120 code cells, about 10 minutes)
and the 38 unit tests pass, and `docker compose up --build` loaded `daily_derived` (10,926 days),
`reconciliation` (7,276 matched, 3,555 mismatched, 95 missing at the vendor) and `metrics`. A
separate script that rebuilt the daily bars, the vendor comparison and all four metrics from the
raw files, without the `marketsim` module, agreed on every day and every count. The notebook and
the pipeline both rewrite all seven files in `output/` unchanged.

T18 verification: every table the notebook saves is built by a function from `marketsim/cleaning.py`
(the notebook's own helpers only profile and check). The 48 unit tests pass, including 10 new ones for
the calendar, event, bar-value, vendor and expected-day rules. `python -m marketsim.pipeline`, run
without Docker, rebuilt all seven files in `output/` byte-identical in about 2.5 minutes.

T19 verification on 18 October 2026: a fresh clone from GitHub (no `.venv`, no `data/silver/`), run
as a separate Compose project on spare ports, completed `docker compose up --build` with exit code 0
in about 9.5 minutes including the image build. PostgreSQL held all 14 tables, and the five curated
tables had exactly the rows of their files in `output/` (4,240,455, 35,723, 10,926, 10,926 and 10,952).
The rerun left every committed file unchanged in git. Loading in slices of 200,000 rows and checking
Parquet one column at a time lowered the pipeline's peak memory from 5.8 GB to 4.3 GB; after that
change, all 14 tables had the same column types (209 columns), row counts and row checksums as before.

T20 verification: a script compared the Decide tables of notebook 01 with the data dictionary: all 102
decision IDs appear exactly once, with the same meaning, plus the 17 decisions of T0, T1, T18 and T19, which
have no notebook section. The five required policies each state the rule, why, what it changes and the
options not taken, with counts taken from the outputs.

T21 verification: every count in the findings was recomputed from the outputs. All 40 findings have the four
parts (evidence, how detected, decision, rows affected), each with its final count after deduplication and the
§4 order, and the index at the top lists the same 40 in the same order; a script checks both. Every one of the
22 problems of the initial profile maps to a finding.

T22 verification on 18 October 2026, the final check: a fresh clone of the final GitHub state, with nothing
copied in, completed `docker compose up --build` with exit code 0 (peak memory 4.4 GB). PostgreSQL held all
14 tables, the five curated tables matched their files in `output/` row for row, and git showed no change at
all, so every committed output was reproduced byte for byte. The metrics were the committed ones: bar
completeness 0.998975, OHLC validity 0.999700, reconciliation 0.671775 (0.638907 as delivered), rejected
0.008353 and late 0.004999. The full notebook, run once more with the final code, executed all 120 code cells
in order without an error or a warning, and printed the same results as the committed notebook.
