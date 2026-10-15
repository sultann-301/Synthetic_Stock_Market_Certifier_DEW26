# M1: Sources, containers, cleaning

MarketSim Milestone 1: turn seven raw files in three formats into one canonical bar table plus a
rejects table, and document every decision on the way. Due Monday 19 October 2026, 23:59.

## Layout

| Path | What it holds |
|---|---|
| `data/raw/` | The course pack (`marketsim-pack-v1`, 9 files) exactly as delivered, plus `SHA256SUMS`. Never edited. |
| `notebooks/01_each_table.ipynb` | Each raw file on its own: read, profile, problems, decisions, per-file cleaning. The profiling deliverable. |
| `profile_data.py`, `reports/`, `data_problems.md` | The initial full-data profile: the starting point for the findings. |
| `docs/data_quality_findings.md` | Each problem found, how it was detected, and the decision. Filled in task by task. |
| `docs/data_dictionary.md` | Every policy and decision with its reason, and the columns of the curated tables. |

Still to come: `docker-compose.yml` (T1), `notebooks/02_connect_tables.ipynb` (T10), `output/` (T15),
the `marketsim/` cleaning package (T18) and the Docker run (T19).

## Set up, once

Python 3.11 or 3.12. Run these from this `M1` folder.

Windows (PowerShell):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

<<<<<<< Updated upstream
macOS or Linux:
=======
## Reproduce

### Database setup (roadmap T1)

Install and start Docker Desktop. From the repository root:

```sh
cd M1
docker compose up -d --wait
docker compose ps
```

This starts PostgreSQL (the database) and Adminer (a web page for viewing it),
following [roadmap task T1](https://claude.ai/artifact/WayYoT631CywA8KDzcs9em).
No data is loaded yet.

Open <http://localhost:8080> and log in:

| Field | Value |
|---|---|
| System | PostgreSQL |
| Server | postgres |
| Username | marketsim |
| Password | marketsim_local |
| Database | marketsim |

Programs on your laptop connect to `localhost:5433`; Adminer uses `postgres:5432`
inside Docker. Both published ports are limited to your laptop.
The project name `marketsim_m1` keeps these containers separate from the lab stack.
Port 8080 must still be free.

The public login defaults are for local coursework only. Optional overrides go in
`.env` (already ignored by Git); copy [.env.example](.env.example) to start.
Postgres applies these settings when creating a new database; changing them later
does not change an existing database's login.

Run `docker compose down` to stop. The named volume preserves the database.
Do not add `--volumes` unless you intend to delete its stored data.

### Initial profile

From the repository root, create a local environment and run:
>>>>>>> Stashed changes

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

In Antigravity (or VS Code), open the repository, open `M1/notebooks/01_each_table.ipynb`, and choose
the `M1/.venv` interpreter as the notebook kernel. If PowerShell refuses to run `Activate.ps1`, skip it:
the kernel picker uses `.venv` without activating it. The notebook's setup cells print the library
versions and check every raw file against `SHA256SUMS`.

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
