# M1: Sources, containers, cleaning

MarketSim Milestone 1: turn seven raw files in three formats into one canonical bar table plus a
rejects table, and document every decision on the way. Due Monday 19 October 2026, 23:59.

## Layout

| Path | What it holds |
|---|---|
| `data/raw/` | The course pack (`marketsim-pack-v1`, 9 files) exactly as delivered, plus `SHA256SUMS`. Never edited. |
| `notebooks/01_each_table.ipynb` | Each raw file on its own: read, profile, problems, decisions, per-file cleaning. The profiling deliverable. |
| `data/silver/` | The cleaned table of each file, written by notebook 01 for notebook 02. Not committed: run notebook 01 from top to bottom to rebuild it. |
| `profile_data.py`, `reports/`, `data_problems.md` | The initial full-data profile: the starting point for the findings. |
| `docs/data_quality_findings.md` | Each problem found, how it was detected, and the decision. Filled in task by task. |
| `docs/data_dictionary.md` | Every policy and decision with its reason, and the columns of the curated tables. |
| `docker-compose.yml`, `.env.example` | PostgreSQL and Adminer for the curated tables. |

Still to come: `notebooks/02_connect_tables.ipynb` (T10), `output/` (T15), the `marketsim/` cleaning
package (T18) and the pipeline service in Docker (T19).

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
docker compose up -d     # start both; the first run downloads the images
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
