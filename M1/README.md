# M1: Sources, containers, cleaning

MarketSim Milestone 1: turn seven raw files in three formats into one canonical bar table plus a
rejects table, and document every decision on the way. Due Monday 19 October 2026, 23:59.

## Layout

| Path | What it holds |
|---|---|
| `data/raw/` | The course pack (`marketsim-pack-v1`, 9 files) exactly as delivered, plus `SHA256SUMS`. Never edited. |
| `notebooks/01_each_table.ipynb` | Each raw file on its own: read, profile, problems, decisions, per-file cleaning. The profiling deliverable. |
| `data/silver/` | Prepared tables, rebuilt by the notebook or standalone runner. Not committed. |
| `output/` | The curated tables: `canonical_bars/` (one Parquet file per run) and `rejects.parquet` (T15), `daily_derived.parquet` and `reconciliation.csv` (T16), `metrics.csv` (T17). Committed; a rerun writes identical files. |
| `marketsim/` | The reusable module: `cleaning.py` holds every step as a function (a map at the top lists which function does which task), and `pipeline.py` runs them in order. |
| `tests/` | 48 unit tests on small hand-made cases, one file per area: `python -m unittest discover -s tests`. |
| `profile_data.py`, `reports/`, `data_problems.md` | The initial full-data profile: the starting point for the findings. |
| `docs/data_quality_findings.md` | Each problem found, how it was detected, and the decision. Filled in task by task. |
| `docs/data_dictionary.md` | Every policy and decision with its reason, and the columns of the curated tables. |
| `docs/metrics.md` | The four Milestone 1 metrics, each with its population, window and null policy. |
| `docker-compose.yml`, `.env.example` | PostgreSQL and Adminer for the curated tables. |

T10 to T17 continue in notebook 01. Its readers and cleaning functions are shared with
the command-line runner in [marketsim/cleaning.py](marketsim/cleaning.py).
The notebook keeps the inspection, explanations and checks; it imports the same
functions that Docker runs.

The runner writes every curated output of Milestone 1: the bar and rejects tables (T15), the daily
bars and the vendor reconciliation (T16), and the four metrics (T17).

## Reproduce the current processing

From a fresh clone, start Docker Desktop, then run from `M1`:

```sh
docker compose up --build
```

The pipeline checks the raw checksums, reads and prepares the seven M1 inputs, saves nine
prepared tables to `data/silver/` and the five curated outputs to `output/`, verifies that every
file reads back identically, and loads all of them into PostgreSQL's `marketsim` schema. The pipeline exits with code 0
when done; PostgreSQL and Adminer keep running. Check the exit code from another terminal:

```sh
docker compose ps -a
docker compose logs pipeline
```

In Adminer, select database `marketsim` and schema `marketsim` to see the tables.
`canonical_bars` is the milestone's bar table: the 4,240,455 accepted bars in the §5 shape, with
primary key `bar_id` (see the data dictionary). `bars_adjusted` (the bars after T14) holds every bar with its flags, `reject_reason` (empty means
accepted: 4,240,455 bars) and the split-adjusted `adj_factor` and `adj_close`. `rejects` lists the
35,723 rejected records (35,720 bars and 3 events), each with its source file and row, one reason
and its raw payload. `daily_derived` holds one daily bar per run, company and day (10,926), and
`reconciliation` compares each of those days with the vendor's (`matched`, `mismatched`,
`missing_at_vendor`, `missing_in_ours`). `metrics` holds the four Milestone 1 metrics per run and for all runs, and
completeness per run, company and day; [docs/metrics.md](docs/metrics.md) gives the policy behind each value. Tables named `bars_resolved`, `bars_session_checked` or
`bars_checked`, left by earlier runs, can be ignored.
The other outputs are `exchange_calendar`, `symbols`, `symbol_history`, `symbol_versions`,
`sim_runs_timed`, `events_resolved`, `vendor_resolved` and `expected_company_days`.
The notebook also saves intermediate tables such as `bars_timed`; older intermediate
tables may remain from earlier runs. Use the resolved tables for subsequent steps.

To rerun after a successful run:

```sh
docker compose run --rm pipeline
```

Each run replaces only these generated database tables in one transaction. A failed
load rolls back database changes. Parquet files are replaced one at a time; if a run
fails, rerun it to finish refreshing all files. Raw data is mounted read-only.
Do not manually edit generated tables: the next run replaces them.

PostgreSQL stores timestamp instants in UTC, except columns ending in `_local`, which hold
New York wall-clock time without a zone; the Parquet files retain named time zones.
Calendar duration columns (`session_open`, `session_close`) are integer nanoseconds
in PostgreSQL, matching pandas' duration storage; `session_minutes` is ordinary minutes.

To run without Docker after installing the Python requirements:

```sh
python -m marketsim.pipeline
python -m unittest discover -s tests
```

Without `DATABASE_URL`, the command writes and verifies the files only. Compose supplies
the database connection through `DATABASE_URL` and the standard `PG*` environment variables.
Use the `.venv` Python executable or activate that environment first.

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
