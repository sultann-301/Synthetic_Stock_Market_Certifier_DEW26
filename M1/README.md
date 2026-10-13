# M1: Initial data inspection and profiling

This folder contains a read-only initial inspection of the six requested MarketSim files. Raw data stays in `~/Downloads/marketsim-pack-v1`.

## Initial findings

| File | Rows | Main observations |
|---|---:|---|
| bars_1m.parquet | 4,276,175 | 15,120 extra rows beyond distinct raw run/ticker/ts keys, 854 missing closes, 1,282 OHLC envelope violations, 853 negative volumes and 266 unparseable timestamps. |
| exchange_calendar.csv | 129 | Five nontrading dates have blank session times. Calendar includes 2025-07-01 beyond the configured simulation window. |
| sim_runs.json | 4 | Three distinct run IDs. RUN-2025B appears twice with different creation timestamps. RUN-2025C annual sigma is 18 versus 0.18 in the other runs. Confirm units and revision semantics. |
| symbol_history.csv | 3 | Changes cover ticker, sector and shares outstanding. All security IDs exist in the master; historical ticker names must remain joinable. |
| symbols.csv | 31 | Thirty distinct security IDs. SEC009 appears as ISTK and istk with different company-name casing. Thirty blank delisting dates may mean still listed. |
| vendor_daily.csv | 10,831 | No missing values or duplicate run/date/ticker keys; no nonpositive prices, OHLC envelope violations or negative volumes. |

The bar feed mixes local timestamps in A/C and UTC timestamps in B, with some day/month strings. The parser honors offsets, interprets naive timestamps in America/New_York and accounts for daylight saving. It finds 78 receipts before their interpreted bar start, 11,346 bars on dates absent/nontrading in the supplied calendar, and 5,475 outside supplied session times. These counts can overlap.

There are 10,959 observed bar-day groups; 1,352 have unique minute counts that differ from the supplied session duration. Daily reconciliation finds 128 keys present in only one source, price mismatches in 182/234/233/201 matched groups for open/high/low/close respectively, and volume mismatches in 8,694. These compare the raw records, so duplicate bars and missing values can contribute to discrepancies. They do not establish which source is correct.

Before cleaning, agree on how to resolve duplicate bar arrivals and run revisions, review malformed timestamps and negative volumes, and apply dated security history when checking listing eligibility. The initial scan does not infer entirely absent symbol-days or validate the exchange calendar against an external source.

## Read the results

- [Data problems](data_problems.md): numbered explanations of each issue, affected counts and interpretation limits.
- [Inspection report](reports/inspection_report.md): inventory, schemas, missing values, duplicate keys and findings.
- [Detailed profiles](reports/profiles.json): numeric summaries and percentiles, common values, date ranges, five sample records, source SHA-256 fingerprints, check examples and run coverage.
- [Column profiles](reports/column_profiles.csv): one row per column for all six files.
- [Quality checks](reports/quality_checks.csv): counts and assumptions for every check, including checks with no findings.
- [Minute coverage](reports/bars_daily_coverage.csv): OHLCV aggregates and expected versus observed minute counts per run/day/ticker.

## Reproduce

From the repository root, create a local environment and run:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r M1/requirements.txt
.venv/bin/python M1/profile_data.py --data-dir /Users/mws/Downloads/marketsim-pack-v1
.venv/bin/python -m unittest discover -s M1 -p 'test_*.py'
```

`--output-dir` optionally changes the report destination. The default is `M1/reports`. The profiler scans all records, including the entire Parquet file, and needs sufficient RAM for several copies of the minute bars. Numeric fields retain their source precision. Reports contain examples of flagged records; they do not remove or repair them.

Candidate keys are documented in the inspection report. Duplicate key counts include all members of duplicate groups; extra-key counts in JSON exclude the first member. Blank delisting dates and calendar notes can be intentional. `INDEX` is accepted from run metadata rather than requiring an equity-master row. Historical ticker names are accepted from symbol history. Session and timestamp conventions, reconciliation tolerances and completeness limits are stated in the report.
