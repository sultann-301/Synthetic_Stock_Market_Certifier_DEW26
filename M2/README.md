# M2: Contracts, warehouse, storage, Kafka, Spark

MarketSim Milestone 2: validated contracts at every door, a PostgreSQL warehouse, a live trading
session through Kafka, and the Spark analyses that certify each run against the stylized facts.
Due Friday 27 November 2026, 23:59. Built task by task (T0 to T26); this README grows with each task.

## How M2 builds on M1

M2 reuses Milestone 1 without changing anything inside `M1/`, which is already graded:

- **The raw data** is read from [`../M1/data/raw/`](../M1/data/raw/), read-only, and never copied
  (decision M2-T0-1).
- **The cleaning rules** come from M1's own module, [`../M1/marketsim/`](../M1/marketsim/), imported
  where it lives (decision M2-T0-2). Importing `marketsim_m2` makes `import marketsim` work, so the
  batch pipeline and the stream follow exactly the same rules.
- **M1's five policies** (nulls, time convention, symbol resolution, deduplication, reconciliation)
  still hold; [`docs/data_dictionary.md`](docs/data_dictionary.md) links to them.

## Layout

| Path | What it holds |
|---|---|
| `requirements.txt` | The pinned Python packages (Python 3.11). |
| `marketsim_m2/` | The M2 package. `config.py` holds every path in one place; `setup_checks.py` checks the environment and the raw zone. A map at the top of `__init__.py` lists which task wrote which file. |
| `notebooks/00_setup.ipynb` | The setup checks, shown: versions, imports, raw checksums. |
| `tests/` | Unit tests: `python -m unittest discover -s tests`. |
| `docs/data_dictionary.md` | Every M2 decision with its reason, tagged Given or Ours. |
| `docs/data_quality_findings.md` | What the contracts and the stream find that M1 did not cover. |
| `data/` | Large tables the pipeline rebuilds. Not committed (`.gitignore`). |

## Set up, once

Python 3.11. Run these from this `M2` folder.

Windows (PowerShell):

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

macOS or Linux:

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

In Antigravity (or VS Code), open `M2/notebooks/00_setup.ipynb` and choose the `M2/.venv`
interpreter as the kernel. If PowerShell refuses to run `Activate.ps1`, skip it and call
`.\.venv\Scripts\python` directly; the kernel picker uses `.venv` without activating it.
M1 keeps its own `M1/.venv`: the two environments pin different pyarrow versions.

## Check the setup

```powershell
.\.venv\Scripts\python -m unittest discover -s tests
```

Or run notebook 00 top to bottom. Both check that Python is 3.11, that every package is exactly as
pinned, that `marketsim` imports from `M1/`, and that the nine raw files match `M1/data/raw/SHA256SUMS`.

## Verification log

What was run to check each task, and what it showed.

T0 verification on 17 November 2026: `git pull` fast-forwarded to `bbd6cf1` (M1 wording only).
A fresh `M2/.venv` on Python 3.11.9 installed all eleven pinned packages, and `pip check` found no
conflict. Notebook 00 ran top to bottom on that kernel with no error: eleven of eleven packages as
pinned, `marketsim` imported from `M1/marketsim` (55 functions in its cleaning module), and nine of
nine raw files unchanged. The six tests in `tests/test_setup.py` pass.
