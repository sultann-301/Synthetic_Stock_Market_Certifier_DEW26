# Data-quality findings: MarketSim Milestone 1

Graded deliverable: each problem we found in the raw files, how we detected it, and what we decided.
Each roadmap task adds the findings it confirms in the notebooks, so this file grows task by task.

Starting point: the initial full-data profile in [`../data_problems.md`](../data_problems.md) and
[`../reports/`](../reports/). A finding moves here once its task has re-checked it in
`notebooks/01_each_table.ipynb` or `notebooks/02_connect_tables.ipynb`.

Counts come from a full scan of `data/raw/`. Findings can overlap, so their counts must not be added up;
the rejects table gives one reason per row.

## Format

Every finding has an ID (a letter for its file, then a number) and four parts:

- **Evidence:** what was found, with counts.
- **Detected by:** the check that found it, and the notebook section it lives in.
- **Decision:** what the pipeline does about it, ending in a reject reason (`ENUM`) or a non-fatal flag (`flag:NAME`).
- **Rows affected:** the count after the decision.

## exchange_calendar.csv (T2)

## symbols.csv (T3)

## symbol_history.csv (T4)

## sim_runs.json (T5)

## events.json (T6)

## bars_1m.parquet (T7, T8)

## vendor_daily.csv (T9)

## Across tables (T10 to T17)
